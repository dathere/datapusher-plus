# -*- coding: utf-8 -*-
"""
Analysis stage for the DataPusher Plus pipeline.

Handles type inference, statistics, frequency tables, and PII screening.
"""

import os
import csv
import re
import time
import json
from typing import List, Dict, Any

import babel.numbers
from babel.core import UnknownLocaleError

import ckanext.datapusher_plus.utils as utils
import ckanext.datapusher_plus.config as conf
import ckanext.datapusher_plus.datastore_utils as dsu
import ckanext.datapusher_plus.dictionary_stash as dict_stash
from ckanext.datapusher_plus.pii_screening import screen_for_pii
from ckanext.datapusher_plus.jobs.stages.base import BaseStage
from ckanext.datapusher_plus.jobs.context import ProcessingContext


class AnalysisStage(BaseStage):
    """
    Analyzes CSV file to infer types and generate statistics.

    Responsibilities:
    - Extract and sanitize headers
    - Infer data types
    - Generate statistics
    - Create frequency tables
    - Generate preview if needed
    - Normalize dates to RFC3339
    - Screen for PII
    """

    def __init__(self):
        super().__init__(name="Analysis")

    def process(self, context: ProcessingContext) -> ProcessingContext:
        """
        Analyze CSV file and infer schema.

        Args:
            context: Processing context

        Returns:
            Updated context with schema information

        Raises:
            utils.JobError: If analysis fails
        """
        analysis_start = time.perf_counter()

        # Extract headers and sanitize
        original_header_dict = self._extract_headers(context)
        self._sanitize_headers(context)

        # Issue #112: locale-aware number normalization. Resolves a
        # locale (per-resource ``dpp_locale`` → global
        # ``DEFAULT_LOCALE``) or a single-character ``DECIMAL_SEPARATOR``
        # and rewrites comma-decimal / locale-specific numeric cells
        # to dot-decimal before stats inference. No-op when nothing
        # resolves — preserves pre-#112 behavior.
        self._normalize_locale_numbers(context)

        # Create index for faster operations
        self._create_index(context)

        # Get record count if not already available
        record_count = context.dataset_stats.get("RECORD_COUNT")
        if not record_count:
            record_count = self._count_records(context)

        # Check if empty
        if record_count == 0:
            context.logger.warning("Upload skipped as there are zero records.")
            return None

        # Log record count
        unique_qualifier = "unique" if conf.DEDUP else ""
        context.logger.info(f"{record_count} {unique_qualifier} records detected...")

        # Infer types and generate statistics
        headers_dicts, datetimecols_list, resource_fields_stats = (
            self._infer_types_and_stats(context, original_header_dict)
        )

        # Store headers in context
        context.headers_dicts = headers_dicts
        context.headers = [h["id"] for h in headers_dicts]
        context.original_header_dict = original_header_dict

        # Generate frequency tables
        resource_fields_freqs = self._generate_frequency_tables(context)

        # Update field stats with frequency data
        for field, freqs in resource_fields_freqs.items():
            if field in resource_fields_stats:
                resource_fields_stats[field]["freqs"] = freqs

        # Store field stats in context for FormulaStage
        context.resource_fields_stats = resource_fields_stats
        context.resource_fields_freqs = resource_fields_freqs

        # Generate preview if needed
        context.rows_to_copy = record_count
        if conf.PREVIEW_ROWS and record_count > conf.PREVIEW_ROWS:
            context.rows_to_copy = self._generate_preview(context, record_count)

        # Normalize dates to RFC3339
        if datetimecols_list:
            self._normalize_dates(context, datetimecols_list)

        # Analysis complete
        analysis_elapsed = time.perf_counter() - analysis_start
        context.logger.info(
            f"ANALYSIS DONE! Analyzed and prepped in {analysis_elapsed:,.2f} seconds."
        )

        # PII Screening
        self._screen_pii(context)

        # Remove index file
        if context.qsv_index_file and os.path.exists(context.qsv_index_file):
            os.remove(context.qsv_index_file)

        return context

    def _extract_headers(self, context: ProcessingContext) -> Dict[int, str]:
        """
        Extract original headers from CSV.

        Args:
            context: Processing context

        Returns:
            Dictionary mapping column index to original header name

        Raises:
            utils.JobError: If headers cannot be extracted
        """
        try:
            qsv_headers = context.qsv.headers(context.tmp, just_names=True)
        except utils.JobError as e:
            raise utils.JobError(f"Cannot scan CSV headers: {e}")

        original_headers = str(qsv_headers.stdout).strip()
        original_header_dict = {
            idx: ele for idx, ele in enumerate(original_headers.splitlines())
        }
        return original_header_dict

    def _sanitize_headers(self, context: ProcessingContext) -> None:
        """
        Sanitize headers to be database-safe.

        Args:
            context: Processing context

        Raises:
            utils.JobError: If header sanitization fails
        """
        context.logger.info('Checking for "database-safe" header names...')

        try:
            qsv_safenames = context.qsv.safenames(
                context.tmp,
                mode="json",
                reserved=conf.RESERVED_COLNAMES,
                prefix=conf.UNSAFE_PREFIX,
                uses_stdio=True,
            )
        except utils.JobError as e:
            raise utils.JobError(f"Cannot scan CSV headers: {e}")

        unsafe_json = json.loads(str(qsv_safenames.stdout))
        unsafe_headers = unsafe_json["unsafe_headers"]

        if unsafe_headers:
            context.logger.info(
                f'"{len(unsafe_headers)} unsafe" header names found '
                f"({unsafe_headers}). Sanitizing...\""
            )
            qsv_safenames_csv = os.path.join(context.temp_dir, "qsv_safenames.csv")
            # Mirror the ``reserved`` / ``prefix`` args from the detect call
            # above so the sanitize step uses the same rules. Without them
            # qsv falls back to its built-in defaults, which can disagree
            # with what was reported as unsafe — yielding renamed columns
            # that don't match the detection output.
            context.qsv.safenames(
                context.tmp,
                mode="conditional",
                reserved=conf.RESERVED_COLNAMES,
                prefix=conf.UNSAFE_PREFIX,
                output_file=qsv_safenames_csv,
            )
            context.update_tmp(qsv_safenames_csv)
        else:
            context.logger.info("No unsafe header names found...")

    def _normalize_locale_numbers(self, context: ProcessingContext) -> None:
        """
        Locale-aware number normalization (issue #112).

        German CSVs (and other comma-decimal locales) carry numeric
        values like ``57,957`` or ``1.234,56`` that qsv's number parser
        — which only recognizes ``.`` as the decimal separator — infers
        as ``String``. Without preprocessing, DP+ stores them as
        Postgres Text. This helper rewrites those cells to dot-decimal
        ahead of the stats / index pass.

        Resolution order (first non-empty wins):

        1. ``context.resource.get('dpp_locale')`` — per-resource override
        2. ``conf.DEFAULT_LOCALE`` — global default
        3. ``conf.DECIMAL_SEPARATOR`` — single-char escape hatch
        4. None resolved → no-op (preserves pre-#112 behavior)

        Locale paths route through ``babel.numbers.parse_decimal`` so
        the full CLDR shape works: ``57,957`` (de_DE comma decimal),
        ``1.234,56`` (de_DE thousands + decimal), ``57 957,12`` (fr_FR
        space-thousands), etc. The separator-only path uses an anchored
        regex (``^-?\\d+<sep>\\d+$``) for operators who know the
        decimal character but don't have or want CLDR locale info.

        Skip rules — log INFO and short-circuit:

        * ``babel.numbers.get_decimal_symbol(locale_id) == '.'`` — the
          locale already uses dot-decimal (en_US, en_GB, ja_JP, etc.).
          NOTE: ``de_CH`` falls into this bucket; Swiss thousands
          (``'``) aren't stripped in v1 (use ``decimal_separator``).
        * ``babel.core.UnknownLocaleError`` — log WARNING, no-op. We
          deliberately don't fall back to ``DEFAULT_LOCALE`` here:
          operators need to see the misconfiguration, not get silently
          masked.

        Args:
            context: Processing context

        Raises:
            utils.JobError: If the CSV rewrite fails for I/O reasons
                (locale / parse failures never raise — they're logged
                or just leave the cell verbatim).
        """
        # ---- Resolution ----------------------------------------------------
        resource_locale = (context.resource or {}).get("dpp_locale", "") or ""
        global_locale = conf.DEFAULT_LOCALE or ""
        separator = conf.DECIMAL_SEPARATOR or ""

        locale_id = resource_locale.strip() or global_locale.strip()
        separator = separator.strip()

        if not locale_id and not separator:
            return  # Pre-#112 behavior — no preprocessing.

        # ---- Skip rules for the locale path -------------------------------
        if locale_id:
            try:
                decimal_symbol = babel.numbers.get_decimal_symbol(locale_id)
            except UnknownLocaleError:
                context.logger.warning(
                    f"dpp_locale / default_locale = {locale_id!r} is not a "
                    "recognized Babel locale; skipping locale-based number "
                    "normalization for this resource. Fix the identifier "
                    "(e.g. ``de_DE``, ``fr_FR``, ``en_US``) or unset to "
                    "silence this warning."
                )
                return
            if decimal_symbol == ".":
                # Per-resource intent wins: if the operator explicitly
                # declared this resource's locale (or set a global
                # default) and it turns out to be dot-decimal, return
                # unconditionally — do NOT fall through to the
                # separator path. Falling through would silently apply
                # a global ``decimal_separator`` to a resource the
                # operator marked as en_US / de_CH / etc., which is
                # surprising (caught by Copilot review on PR #320).
                # Operators who want the separator escape hatch to
                # apply should leave both locale settings unset.
                context.logger.info(
                    f"Locale {locale_id!r} already uses '.' as decimal "
                    "symbol; skipping number normalization for this "
                    "resource (qsv stats will infer numbers natively). "
                    "Note: de_CH falls into this bucket — Swiss "
                    "thousands-apostrophe stripping isn't applied "
                    "here. If you need ``decimal_separator`` to apply "
                    "to this resource, unset ``dpp_locale`` (or, for "
                    "global default, unset ``default_locale``)."
                )
                return

        # ---- Mode banner + per-path setup ----------------------------------
        # ``sep_re`` is left ``None`` on the locale path so the
        # rewrite helper's branch check stays simple and Pyright
        # doesn't fret about possibly-unbound names.
        sep_re = None
        if locale_id:
            context.logger.info(
                f"Locale-aware number normalization on — using Babel "
                f"locale {locale_id!r}. Cells that parse cleanly in this "
                "locale will be rewritten to dot-decimal fixed-point."
            )
        else:
            context.logger.info(
                f"Decimal-separator normalization on — separator "
                f"{separator!r}. Whole-cell ``^-?\\d+<sep>\\d+$`` values "
                "will be rewritten to dot-decimal."
            )
            # Pre-compile the anchored regex for the separator path.
            # Escape the separator so a regex-special character (e.g.
            # ``.``) doesn't blow up the match.
            sep_re = re.compile(r"^(-?\d+)" + re.escape(separator) + r"(\d+)$")

        # ---- I/O + per-cell rewrite ---------------------------------------
        normalized_csv = os.path.join(
            context.temp_dir, "qsv_locale_normalized.csv"
        )
        per_column_counts: Dict[int, int] = {}
        try:
            with open(context.tmp, "r", encoding="utf-8", newline="") as fh_in, \
                    open(normalized_csv, "w", encoding="utf-8", newline="") as fh_out:
                reader = csv.reader(fh_in)
                writer = csv.writer(fh_out)

                # First row is the (already-sanitized) header — pass through
                # unchanged so column names don't get number-parsed.
                try:
                    header = next(reader)
                except StopIteration:
                    return  # empty file — analysis stage handles record_count == 0
                writer.writerow(header)
                column_names = list(header)

                for row in reader:
                    out_row = []
                    for col_idx, cell in enumerate(row):
                        rewritten = self._rewrite_cell(
                            cell, locale_id, sep_re
                        )
                        if rewritten is not None:
                            out_row.append(rewritten)
                            per_column_counts[col_idx] = (
                                per_column_counts.get(col_idx, 0) + 1
                            )
                        else:
                            out_row.append(cell)
                    writer.writerow(out_row)
        except OSError as e:
            raise utils.JobError(
                f"Locale-aware number normalization I/O failed: {e}"
            )

        # ---- Per-column conversion summary --------------------------------
        if per_column_counts:
            summary_parts = [
                f"{column_names[idx] if idx < len(column_names) else f'col{idx}'}: {count}"
                for idx, count in sorted(per_column_counts.items())
            ]
            context.logger.info(
                "Locale normalization conversions per column — "
                + "; ".join(summary_parts)
            )
        else:
            context.logger.info(
                "Locale normalization completed with 0 cell conversions. "
                "If you expected conversions here, double-check that "
                "``dpp_locale`` / ``default_locale`` matches the actual "
                "format of the numbers in this CSV."
            )

        context.update_tmp(normalized_csv)

    @staticmethod
    def _rewrite_cell(cell, locale_id, sep_re):
        """Return the normalized cell, or ``None`` if the cell is left
        verbatim.

        Pulled out as a staticmethod so per-row logic stays small and
        the two normalization paths (babel / regex) live in one place
        that's easy to unit-test.

        **``strict=True`` is critical.** Under a comma-decimal locale
        like de_DE, ``parse_decimal('12.06.1994', locale='de_DE',
        strict=False)`` returns ``Decimal('12061994')`` — babel treats
        the dots as thousands separators with permissive grouping and
        silently corrupts the date. ``strict=True`` enforces canonical
        grouping (3-digit thousands), so the same input correctly
        raises ``NumberFormatError`` and the cell is left verbatim.
        Valid forms (``57,957``, ``1.234,56``, ``1234,56``) still
        parse cleanly under strict mode. See Copilot review on PR
        #320 for the full repro.
        """
        if not cell:
            # Empty / whitespace-only cells are left verbatim — both
            # ``parse_decimal('')`` and the regex would no-op anyway,
            # but exiting early keeps the exception path off the hot
            # loop.
            return None

        if locale_id:
            # Babel CLDR path: try to parse. On success, format as
            # fixed-point dot-decimal so qsv stats infers Float
            # cleanly. On any parse failure, leave the cell verbatim.
            try:
                value = babel.numbers.parse_decimal(
                    cell, locale=locale_id, strict=True
                )
            except babel.numbers.NumberFormatError:
                return None
            # ``babel.numbers.parse_decimal`` is annotated
            # ``-> decimal.Decimal`` and only ever raises on failure
            # (caught above), so we can ``format`` directly without
            # an isinstance guard. ``format(d, 'f')`` forces
            # fixed-point output — ``str(Decimal('1E-7'))`` would emit
            # scientific notation which qsv doesn't infer as Float.
            return format(value, "f")

        # Separator-only path. Anchored regex — non-matches stay
        # verbatim, no string parsing risk.
        m = sep_re.match(cell)
        if m is None:
            return None
        return f"{m.group(1)}.{m.group(2)}"

    def _create_index(self, context: ProcessingContext) -> None:
        """
        Create QSV index for faster operations.

        Args:
            context: Processing context

        Raises:
            utils.JobError: If index creation fails
        """
        try:
            context.qsv_index_file = context.tmp + ".idx"
            context.qsv.index(context.tmp)
        except utils.JobError as e:
            raise utils.JobError(f"Cannot index CSV: {e}")

    def _count_records(self, context: ProcessingContext) -> int:
        """
        Count records in CSV.

        Args:
            context: Processing context

        Returns:
            Number of records

        Raises:
            utils.JobError: If counting fails
        """
        try:
            qsv_count = context.qsv.count(context.tmp)
            record_count = int(str(qsv_count.stdout).strip())
            context.add_stat("RECORD_COUNT", record_count)
            return record_count
        except utils.JobError as e:
            raise utils.JobError(f"Cannot count records in CSV: {e}")

    def _infer_types_and_stats(
        self, context: ProcessingContext, original_header_dict: Dict[int, str]
    ) -> tuple[List[Dict[str, Any]], List[str], Dict[str, Any]]:
        """
        Infer data types and compile statistics.

        Args:
            context: Processing context
            original_header_dict: Mapping of column index to original header

        Returns:
            Tuple of (headers_dicts, datetimecols_list, resource_fields_stats)

        Raises:
            utils.JobError: If type inference fails
        """
        context.logger.info("Inferring data types and compiling statistics...")

        qsv_stats_csv = os.path.join(context.temp_dir, "qsv_stats.csv")

        # Determine if we need special handling for spatial formats
        spatial_format_flag = context.resource.get("format", "").upper() in [
            "SHP",
            "QGIS",
            "GEOJSON",
        ]

        # Run qsv stats
        try:
            if spatial_format_flag:
                env = os.environ.copy()
                env["QSV_STATS_STRING_MAX_LENGTH"] = str(
                    conf.QSV_STATS_STRING_MAX_LENGTH
                )
                context.qsv.stats(
                    context.tmp,
                    infer_dates=True,
                    dates_whitelist=conf.QSV_DATES_WHITELIST,
                    stats_jsonl=True,
                    prefer_dmy=conf.PREFER_DMY,
                    cardinality=bool(conf.AUTO_INDEX_THRESHOLD),
                    summary_stats_options=conf.SUMMARY_STATS_OPTIONS,
                    output_file=qsv_stats_csv,
                    env=env,
                )
            else:
                context.qsv.stats(
                    context.tmp,
                    infer_dates=True,
                    dates_whitelist=conf.QSV_DATES_WHITELIST,
                    stats_jsonl=True,
                    prefer_dmy=conf.PREFER_DMY,
                    cardinality=bool(conf.AUTO_INDEX_THRESHOLD),
                    summary_stats_options=conf.SUMMARY_STATS_OPTIONS,
                    output_file=qsv_stats_csv,
                )
        except utils.JobError as e:
            raise utils.JobError(f"Cannot infer data types and compile statistics: {e}")

        # Parse stats
        return self._parse_stats(
            context, qsv_stats_csv, original_header_dict
        )

    def _parse_stats(
        self,
        context: ProcessingContext,
        stats_csv: str,
        original_header_dict: Dict[int, str],
    ) -> tuple[List[Dict[str, Any]], List[str], Dict[str, Any]]:
        """
        Parse statistics CSV and build headers dictionary.

        Args:
            context: Processing context
            stats_csv: Path to stats CSV
            original_header_dict: Mapping of column index to original header

        Returns:
            Tuple of (headers_dicts, datetimecols_list, resource_fields_stats)
        """
        headers = []
        types = []
        headers_min = []
        headers_max = []
        headers_cardinality = []
        resource_fields_stats = {}

        with open(stats_csv, mode="r") as inp:
            reader = csv.DictReader(inp)
            for row in reader:
                # Add to stats dictionary
                resource_fields_stats[row["field"]] = {"stats": row}

                fr = {k: v for k, v in row.items()}
                schema_field = fr.get("field", "Unnamed Column")
                if schema_field.startswith("qsv_"):
                    break

                headers.append(schema_field)
                types.append(fr.get("type", "String"))
                headers_min.append(fr["min"])
                headers_max.append(fr["max"])
                if conf.AUTO_INDEX_THRESHOLD:
                    headers_cardinality.append(int(fr.get("cardinality") or 0))

        # Store cardinality for indexing stage
        if conf.AUTO_INDEX_THRESHOLD:
            context.add_stat("HEADERS_CARDINALITY", headers_cardinality)

        # Check for existing datastore resource
        existing = dsu.datastore_resource_exists(context.resource_id)
        context.existing_info = None
        if existing:
            context.existing_info = dict(
                (f["id"], f["info"]) for f in existing.get("fields", []) if "info" in f
            )
        else:
            # Issue #265 — retry-after-failure path. The previous attempt
            # may have already deleted the datastore resource and stashed
            # the dictionary to disk before crashing. In that case the
            # database transaction's ``_rollback_database`` hook never
            # got a chance to fire (the delete happens *here*, outside
            # the transaction block). Without this branch, ``existing``
            # is falsy → ``existing_info`` stays ``None`` → the new
            # datastore resource gets built with no dictionary → and
            # the flow's success ``finally`` clears the orphaned stash,
            # losing the operator's annotations forever.
            #
            # If a stash exists for this resource_id with no live
            # datastore resource, treat it as if the dictionary had
            # been freshly captured: load it into ``existing_info`` so
            # the merge logic below applies it onto the new headers.
            # The on-disk stash is left as-is — its content is already
            # the correct snapshot (the original dictionary, captured
            # before the original delete). If this retry also fails,
            # the same stash is reused on the next attempt.
            stashed = dict_stash.load(context.resource_id)
            if stashed:
                # Surface the stash mtime so operators can distinguish a
                # genuine retry-after-failure (mtime within the last few
                # minutes / hours) from a stale-restore caused by an
                # ancient orphaned stash being applied to an unrelated
                # upload (roborev #2223 LOW finding). A future change
                # could enforce a TTL; for now, visibility is enough.
                stash_age_s: float = 0.0
                try:
                    stash_age_s = time.time() - os.path.getmtime(
                        dict_stash.stash_path(context.resource_id)
                    )
                except OSError:
                    pass
                context.logger.info(
                    f"Found stashed Data Dictionary for "
                    f"{context.resource_id} ({len(stashed)} field(s), "
                    f"stash age {stash_age_s:.0f}s). No live datastore "
                    "resource present — treating as retry-after-failure "
                    "and restoring. (If this age looks stale, the stash "
                    "may be orphaned from an unrelated prior upload.)"
                )
                context.existing_info = stashed

        # Override with types from Data Dictionary.
        #
        # The Data Dictionary stores ``type_override`` as a *Postgres*
        # type (the value of TYPE_MAPPING, e.g. ``"date"``). The code
        # below uses qsv's stat-output types (``"Date"``, ``"DateTime"``,
        # etc.) which then get re-mapped through TYPE_MAPPING to land
        # back at Postgres types — so we need a reverse map here.
        # ``"date": "Date"`` (added for issue #179) prevents an operator's
        # explicit ``date`` override from being silently fallen-through
        # to qsv's ``DateTime`` (and thus mapped back to Postgres
        # ``timestamp``), which is the exact "Date without timestamp"
        # bug.
        if context.existing_info:
            types = [
                {
                    "text": "String",
                    "numeric": "Float",
                    "timestamp": "DateTime",
                    "date": "Date",
                }.get(context.existing_info.get(h, {}).get("type_override"), t)
                for t, h in zip(types, headers)
            ]

        # Delete existing datastore resource
        if existing:
            # Issue #265: stash the data dictionary to disk BEFORE the
            # delete, so the rollback hook in ``prefect_flow`` can
            # restore the operator's annotations if a later stage fails.
            # The existing in-memory ``context.existing_info`` survives
            # only inside this stage's worker — the on-disk stash
            # survives across the whole flow.
            if context.existing_info:
                try:
                    dict_stash.save(context.resource_id, context.existing_info)
                except Exception as e:  # noqa: BLE001 — never block ingestion on stash failure
                    context.logger.warning(
                        f"Could not stash data dictionary for "
                        f"{context.resource_id}: {e}. Proceeding without "
                        "stash; a mid-flow failure may lose the dictionary."
                    )
            context.logger.info(
                f'Deleting existing resource "{context.resource_id}" from datastore.'
            )
            dsu.delete_datastore_resource(context.resource_id)

        # Build headers_dicts
        headers_dicts, datetimecols_list = self._build_headers_dicts(
            context, headers, types, headers_min, headers_max, original_header_dict
        )

        context.logger.info(f"Determined headers and types: {headers_dicts}...")

        return headers_dicts, datetimecols_list, resource_fields_stats

    def _build_headers_dicts(
        self,
        context: ProcessingContext,
        headers: List[str],
        types: List[str],
        headers_min: List[str],
        headers_max: List[str],
        original_header_dict: Dict[int, str],
    ) -> tuple[List[Dict[str, Any]], List[str]]:
        """
        Build headers dictionaries with proper types.

        Args:
            context: Processing context
            headers: List of header names
            types: List of inferred types
            headers_min: List of minimum values
            headers_max: List of maximum values
            original_header_dict: Mapping of column index to original header

        Returns:
            Tuple of (headers_dicts, datetimecols_list)
        """
        default_type = "String"
        temp_headers_dicts = [
            dict(
                id=field[0],
                type=conf.TYPE_MAPPING.get(
                    str(field[1]) if field[1] else default_type, "text"
                ),
            )
            for field in zip(headers, types)
        ]

        # Build final headers_dicts with smartint resolution
        datetimecols_list = []
        headers_dicts = []

        for idx, header in enumerate(temp_headers_dicts):
            if header["type"] == "smartint":
                # Select best integer type based on min/max
                if (
                    int(headers_max[idx]) <= conf.POSTGRES_INT_MAX
                    and int(headers_min[idx]) >= conf.POSTGRES_INT_MIN
                ):
                    header_type = "integer"
                elif (
                    int(headers_max[idx]) <= conf.POSTGRES_BIGINT_MAX
                    and int(headers_min[idx]) >= conf.POSTGRES_BIGINT_MIN
                ):
                    header_type = "bigint"
                else:
                    header_type = "numeric"
            else:
                header_type = header["type"]

            if header_type == "timestamp":
                datetimecols_list.append(header["id"])

            info_dict = dict(label=original_header_dict.get(idx, "Unnamed Column"))
            headers_dicts.append(
                dict(id=header["id"], type=header_type, info=info_dict)
            )

        # Preserve data dictionary from existing resource
        if context.existing_info:
            for h in headers_dicts:
                if h["id"] in context.existing_info:
                    info = context.existing_info[h["id"]].copy()
                    if not info.get("label"):
                        info["label"] = h["info"]["label"]
                    h["info"] = info
                    # Apply type overrides
                    type_override = info.get("type_override")
                    if type_override in list(conf.TYPE_MAPPING.values()):
                        h["type"] = type_override

        return headers_dicts, datetimecols_list

    def _generate_frequency_tables(
        self, context: ProcessingContext
    ) -> Dict[str, List[Dict[str, str]]]:
        """
        Generate frequency tables for each column.

        Args:
            context: Processing context

        Returns:
            Dictionary mapping field names to frequency data

        Raises:
            utils.JobError: If frequency table generation fails
        """
        qsv_freq_csv = os.path.join(context.temp_dir, "qsv_freq.csv")

        try:
            context.qsv.frequency(
                context.tmp, limit=conf.QSV_FREQ_LIMIT, output_file=qsv_freq_csv
            )
        except utils.JobError as e:
            raise utils.JobError(f"Cannot create a frequency table: {e}")

        resource_fields_freqs = {}
        try:
            with open(qsv_freq_csv, "r") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    field = row["field"]
                    if field not in resource_fields_freqs:
                        resource_fields_freqs[field] = []

                    resource_fields_freqs[field].append(
                        {
                            "value": row["value"],
                            "count": row["count"],
                            "percentage": row["percentage"],
                        }
                    )
            context.logger.log(5, f"Resource fields freqs: {resource_fields_freqs}")
        except IOError as e:
            raise utils.JobError(f"Could not open frequency CSV file: {e}")

        return resource_fields_freqs

    def _generate_preview(self, context: ProcessingContext, record_count: int) -> int:
        """
        Generate a preview slice of the data.

        Args:
            context: Processing context
            record_count: Total number of records

        Returns:
            Number of rows in preview

        Raises:
            utils.JobError: If preview generation fails
        """
        qsv_slice_csv = os.path.join(context.temp_dir, "qsv_slice.csv")

        if conf.PREVIEW_ROWS > 0:
            # Positive: slice from beginning
            context.logger.info(f"Preparing {conf.PREVIEW_ROWS}-row preview...")
            try:
                context.qsv.slice(
                    context.tmp, length=conf.PREVIEW_ROWS, output_file=qsv_slice_csv
                )
            except utils.JobError as e:
                raise utils.JobError(f"Cannot create a preview slice: {e}")
            rows_to_copy = conf.PREVIEW_ROWS
        else:
            # Negative: slice from end
            slice_len = abs(conf.PREVIEW_ROWS)
            context.logger.info(f"Preparing {slice_len}-row preview from the end...")
            try:
                context.qsv.slice(
                    context.tmp, start=-1, length=slice_len, output_file=qsv_slice_csv
                )
            except utils.JobError as e:
                raise utils.JobError(f"Cannot create a preview slice from the end: {e}")
            rows_to_copy = slice_len

        context.update_tmp(qsv_slice_csv)
        context.add_stat("PREVIEW_FILE_SIZE", os.path.getsize(qsv_slice_csv))
        context.add_stat("PREVIEW_RECORD_COUNT", rows_to_copy)

        return rows_to_copy

    def _normalize_dates(
        self, context: ProcessingContext, datetimecols_list: List[str]
    ) -> None:
        """
        Normalize date columns to RFC3339 format.

        Args:
            context: Processing context
            datetimecols_list: List of datetime column names

        Raises:
            utils.JobError: If date normalization fails
        """
        qsv_applydp_csv = os.path.join(context.temp_dir, "qsv_applydp.csv")
        datecols = ",".join(datetimecols_list)

        context.logger.info(
            f'Formatting dates "{datecols}" to ISO 8601/RFC 3339 format '
            f"with PREFER_DMY: {conf.PREFER_DMY}..."
        )

        try:
            context.qsv.datefmt(
                datecols,
                context.tmp,
                prefer_dmy=conf.PREFER_DMY,
                output_file=qsv_applydp_csv,
            )
        except utils.JobError as e:
            raise utils.JobError(f"Applydp error: {e}")

        context.update_tmp(qsv_applydp_csv)

    def _screen_pii(self, context: ProcessingContext) -> None:
        """
        Screen for Personally Identifiable Information.

        Args:
            context: Processing context
        """
        if conf.PII_SCREENING:
            piiscreening_start = time.perf_counter()
            context.pii_found, context.pii_candidate_count = screen_for_pii(
                context.tmp,
                context.resource,
                context.qsv,
                context.temp_dir,
                context.logger,
            )
            piiscreening_elapsed = time.perf_counter() - piiscreening_start
            context.logger.info(
                f"PII screening completed in {piiscreening_elapsed:,.2f} seconds"
            )

        context.add_stat("PII_SCREENING", conf.PII_SCREENING)
        context.add_stat("PII_FOUND", context.pii_found)
