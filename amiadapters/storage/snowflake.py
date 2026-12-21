from abc import ABC, abstractmethod
from datetime import datetime, time, timedelta
import logging
from typing import List, Set

import pytz
from pytz.tzinfo import DstTzInfo

from amiadapters.metrics.base import Metrics, seconds_since
from amiadapters.models import (
    GeneralMeter,
    GeneralMeterAlert,
    GeneralMeterRead,
    GeneralMeterUnitOfMeasure,
    MeterAlertSource,
)
from amiadapters.configuration.models import (
    ConfiguredStorageSink,
    MeterAlertConfiguration,
)
from amiadapters.outputs.base import ExtractOutput
from amiadapters.storage.base import BaseAMIStorageSink, BaseAMIDataQualityCheck
from amiadapters.utils.conversions import map_reading

logger = logging.getLogger(__name__)


READINGS_TABLE_NAME = "readings"
METERS_TABLE_NAME = "meters"
METER_ALERTS_TABLE_NAME = "meter_alerts"


class RawSnowflakeTableLoader(ABC):
    """
    Abstraction used during raw Snowflake loads to keep code DRY.
    """

    @abstractmethod
    def table_name(self) -> str:
        """
        Name of the raw data table, e.g. "subeca_account_base"
        """
        pass

    @abstractmethod
    def columns(self) -> List[str]:
        """
        List of column names for the Snowflake table. Should match the order of the data in the tuples from `prepare_raw_data`.
        Omit org_id and created_time, those are added automatically.
        """
        pass

    @abstractmethod
    def unique_by(self) -> List[str]:
        """
        List of column names that constitute the unique key on the Snowflake table. For a device/meter table, often the device ID field.
        For readings tables, often the device ID plus the flowtime field.
        """
        pass

    @abstractmethod
    def prepare_raw_data(self, extract_outputs: ExtractOutput) -> List[tuple]:
        """
        Defines how to get the raw data for this table out of the ExtractOutput object.
        Return as list of tuples that will be inserted into Snowflake table.
        """
        pass


class RawSnowflakeLoader:
    """
    An adapter must define how it stores raw data in Snowflake because, by nature,
    raw data schemas are specific to the adapter. This abstract class
    allows an adapter to define its implementation, then pass it up to
    the Snowflake sink abstractions during instantiation.
    """

    def __init__(self, table_loaders: List[RawSnowflakeTableLoader] = None):
        self.table_loaders = table_loaders

    @classmethod
    def with_table_loaders(
        cls, table_loaders: List[RawSnowflakeTableLoader]
    ) -> "RawSnowflakeLoader":
        """
        Factory method to create a RawSnowflakeLoader with specified table loaders.
        """
        return cls(table_loaders=table_loaders)

    def load(
        self,
        run_id: str,
        org_id: str,
        org_timezone: DstTzInfo,
        extract_outputs: ExtractOutput,
        snowflake_conn,
    ):
        """
        Using a Snowflake connection and output controller, get the raw
        data and store it in Snowflake.
        """
        for table_loader in self.table_loaders:
            raw_data = table_loader.prepare_raw_data(extract_outputs)
            self._load_raw_data_for_table(
                run_id=run_id,
                org_id=org_id,
                org_timezone=org_timezone,
                snowflake_conn=snowflake_conn,
                raw_data=raw_data,
                columns=table_loader.columns(),
                table=table_loader.table_name(),
                unique_by=table_loader.unique_by(),
            )

    def _load_raw_data_for_table(
        self,
        run_id: str,
        org_id: str,
        org_timezone: DstTzInfo,
        snowflake_conn,
        raw_data: List,
        table: str,
        unique_by: List[str],
        columns: Set[str] = None,
    ) -> None:
        """
        Extracts raw data from intermediate outputs and loads it into a Snowflake raw data table using an upsert (MERGE) operation.
        Args:
            run_id (str): Unique identifier for the current run or job.
            org_id (str): Organization identifier. Used to scope data to a specific organization in the Snowflake table.
            org_timezone (DstTzInfo): Timezone information for the organization. Used to correctly localize datetime fields during data load.
            snowflake_conn: Active Snowflake connection object.
            raw_data (List): List of dataclass instances representing the raw data to be loaded.
            fields (Set[str]): Set of dataclass field names to include in the load. Must match Snowflake table column names.
            table (str): Name of the target raw data table in Snowflake.
            unique_by (List[str]): List of field names (in addition to org_id) that uniquely identify a row in the base table.
            columns (Set[str], optional): Set of Snowflake table column names. If not provided, defaults to `fields`.
        Notes:
            - Assumes the target table includes 'org_id' and 'created_time' columns.
            - Performs upsert by creating a temporary table and executing a MERGE query.
        """
        temp_table = f"temp_{table}"
        unique_by = [u.lower() for u in unique_by]
        self._create_temp_table_with_raw_data(
            snowflake_conn,
            temp_table,
            table,
            org_timezone,
            org_id,
            raw_data,
            columns,
        )
        self._merge_raw_data_from_temp_table(
            snowflake_conn,
            table,
            temp_table,
            columns,
            unique_by,
        )

    def _create_temp_table_with_raw_data(
        self,
        snowflake_conn,
        temp_table,
        table,
        org_timezone,
        org_id,
        raw_data,
        columns=None,
    ) -> None:
        """
        Insert every object in raw_data into a temp copy of the table.
        """
        logger.info(f"Prepping for raw load to table {table}")

        # Create the temp table
        create_temp_table_sql = (
            f"CREATE OR REPLACE TEMPORARY TABLE {temp_table} LIKE {table};"
        )
        snowflake_conn.cursor().execute(create_temp_table_sql)

        # Insert raw data
        columns_as_comma_str = ", ".join(columns)
        qmarks = "?, " * (len(columns) - 1) + "?"
        insert_temp_data_sql = f"""
            INSERT INTO {temp_table} (org_id, created_time, {columns_as_comma_str}) 
                VALUES (?, ?, {qmarks})
        """
        created_time = datetime.now(tz=org_timezone)
        # Prepend org_id and created_time to each data tuple
        rows = [
            (
                org_id,
                created_time,
            )
            + i
            for i in raw_data
        ]
        snowflake_conn.cursor().executemany(insert_temp_data_sql, rows)

    def _merge_raw_data_from_temp_table(
        self,
        snowflake_conn,
        table: str,
        temp_table: str,
        columns: Set[str],
        unique_by: List[str],
    ) -> None:
        """
        Merge data from temp table into the base table using the unique_by keys
        """
        columns_lower = list(column.lower() for column in columns)
        columns_without_unique_by = [
            name for name in columns_lower if name not in unique_by
        ]
        logger.info(f"Merging {temp_table} into {table}")
        merge_sql = f"""
            MERGE INTO {table} AS target
            USING (
                -- Use GROUP BY to ensure there are no duplicate rows before merge
                SELECT 
                    org_id,
                    {", ".join(unique_by)}
                    {("," + ", ".join([f"max({name}) as {name}" for name in columns_without_unique_by])) if columns_without_unique_by else ""}, 
                    max(created_time) as created_time
                FROM {temp_table} t
                GROUP BY org_id, {", ".join(unique_by)}
            ) AS source
            ON source.org_id = target.org_id 
                {" ".join(f"AND source.{i} = target.{i}" for i in unique_by)}
            WHEN MATCHED THEN
                UPDATE SET
                    target.created_time = source.created_time,
                    {",".join([f"target.{name} = source.{name}" for name in columns_lower])}
            WHEN NOT MATCHED THEN
                INSERT (org_id, {", ".join(name for name in columns_lower)}, created_time) 
                        VALUES (source.org_id, {", ".join(f"source.{name}" for name in columns_lower)}, source.created_time)
        """
        snowflake_conn.cursor().execute(merge_sql)


class SnowflakeStorageSink(BaseAMIStorageSink):
    """
    AMI Storage Sink for Snowflake database.
    """

    def __init__(
        self,
        org_id: str,
        org_timezone: DstTzInfo,
        sink_config: ConfiguredStorageSink,
        raw_loader: RawSnowflakeLoader,
        meter_alerts: MeterAlertConfiguration,
        metrics: Metrics,
    ):
        self.org_id = org_id
        self.org_timezone = org_timezone
        self.raw_loader = raw_loader
        super().__init__(sink_config, meter_alerts, metrics)

    def store_raw(self, run_id: str, extract_outputs: ExtractOutput):
        """
        Store raw data using the specified RawSnowflakeLoader.
        """
        with self.metrics.timed_task(
            "snowflake_storage_sink.store_raw",
            tags={"org_id": self.org_id},
        ):
            # Adapter may choose not to specify a raw data loader. If so, skip it.
            if self.raw_loader is None:
                return
            conn = self.sink_config.connection()
            return self.raw_loader.load(
                run_id, self.org_id, self.org_timezone, extract_outputs, conn
            )

    def store_transformed(
        self, run_id: str, meters: List[GeneralMeter], reads: List[GeneralMeterRead]
    ):
        """
        Store transformed data into our generalized tables in Snowflake.
        """
        with self.metrics.timed_task(
            "snowflake_storage_sink.store_transformed",
            tags={"org_id": self.org_id},
        ):
            conn = self.sink_config.connection()
            self._upsert_meters(meters, conn)
            self._upsert_reads(reads, conn)
            self.metrics.incr(
                "snowflake_storage_sink.meters_stored",
                len(meters),
                tags={"org_id": self.org_id},
            )
            self.metrics.incr(
                "snowflake_storage_sink.reads_stored",
                len(reads),
                tags={"org_id": self.org_id},
            )

    def store_transformed_meter_alerts(
        self, run_id: str, alerts: List[GeneralMeterAlert]
    ):
        """
        Store transformed meter alerts into our meter alerts tables in Snowflake.
        """
        with self.metrics.timed_task(
            "snowflake_storage_sink.store_transformed_alerts",
            tags={"org_id": self.org_id},
        ):
            self._verify_alerts_have_required_fields(alerts)
            self._verify_no_duplicate_alerts(alerts)
            conn = self.sink_config.connection()
            self._upsert_extracted_meter_alerts(alerts, conn)
            self.metrics.incr(
                "snowflake_storage_sink.alerts_stored",
                len(alerts),
                tags={"org_id": self.org_id},
            )

    def _upsert_meters(
        self,
        meters: List[GeneralMeter],
        conn,
        row_active_from=None,
        table_name=METERS_TABLE_NAME,
    ):
        self._verify_no_duplicate_meters(meters)

        if row_active_from is None:
            row_active_from = datetime.now(tz=pytz.UTC)

        temp_table_name = f"temp_{table_name}"
        create_temp_table_sql = (
            f"CREATE OR REPLACE TEMPORARY TABLE {temp_table_name} LIKE {table_name};"
        )
        conn.cursor().execute(create_temp_table_sql)

        insert_to_temp_table_sql = f"""
            INSERT INTO {temp_table_name} (
                org_id, device_id, account_id, location_id, meter_id, 
                endpoint_id, meter_install_date, meter_size, meter_manufacturer, 
                multiplier, location_address, location_city, location_state, location_zip,
                row_active_from
            ) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        rows = [self._meter_tuple(m, row_active_from) for m in meters]
        conn.cursor().executemany(insert_to_temp_table_sql, rows)

        # We use a Type 2 Slowly Changing Dimension pattern for our meters table
        # Our implementation follows a pattern in this blog post: https://medium.com/@amit-jsr/implementing-scd2-in-snowflake-slowly-changing-dimension-type-2-7ff793647150
        # It's extremely important that the source table has no duplicates on the "merge_key"!
        # Also, if new columns are added, be careful to update this query in each place column names are referenced.
        merge_sql = f"""
            MERGE INTO {table_name} AS target
            USING(
                SELECT CONCAT(tm.org_id, '|', tm.device_id) as merge_key, tm.*
                FROM {temp_table_name} tm
                
                UNION ALL
                
                SELECT NULL as merge_key, tm2.*
                FROM {temp_table_name} tm2
                JOIN {table_name} m2 ON tm2.org_id = m2.org_id AND tm2.device_id = m2.device_id
                WHERE m2.row_active_until IS NULL AND
                    ARRAY_CONSTRUCT(tm2.account_id, tm2.location_id, tm2.meter_id, tm2.endpoint_id, tm2.meter_install_date, tm2.meter_size, tm2.meter_manufacturer, tm2.multiplier, tm2.location_address, tm2.location_city, tm2.location_state, tm2.location_zip)
                    <>
                    ARRAY_CONSTRUCT(m2.account_id, m2.location_id, m2.meter_id, m2.endpoint_id, m2.meter_install_date, m2.meter_size, m2.meter_manufacturer, m2.multiplier, m2.location_address, m2.location_city, m2.location_state, m2.location_zip)
            ) AS source

            ON CONCAT(target.org_id, '|', target.device_id) = source.merge_key
            WHEN MATCHED
                AND target.row_active_until IS NULL
                AND ARRAY_CONSTRUCT(target.account_id, target.location_id, target.meter_id, target.endpoint_id, target.meter_install_date, target.meter_size, target.meter_manufacturer, target.multiplier, target.location_address, target.location_city, target.location_state, target.location_zip)
                    <>
                    ARRAY_CONSTRUCT(source.account_id, source.location_id, source.meter_id, source.endpoint_id, source.meter_install_date, source.meter_size, source.meter_manufacturer, source.multiplier, source.location_address, source.location_city, source.location_state, source.location_zip)
            THEN
                UPDATE SET
                    target.row_active_until = '{row_active_from.isoformat()}'
            WHEN NOT MATCHED THEN
                INSERT (org_id, device_id, account_id, location_id, meter_id, 
                        endpoint_id, meter_install_date, meter_size, meter_manufacturer, 
                        multiplier, location_address, location_city, location_state, location_zip,
                        row_active_from)
                VALUES (source.org_id, source.device_id, source.account_id, source.location_id, source.meter_id, 
                        source.endpoint_id, source.meter_install_date, source.meter_size, source.meter_manufacturer, 
                        source.multiplier, source.location_address, source.location_city, source.location_state, source.location_zip,
                        '{row_active_from.isoformat()}');
        """
        conn.cursor().execute(merge_sql)

    def _upsert_extracted_meter_alerts(
        self,
        alerts: List[GeneralMeterAlert],
        conn,
        meter_alerts_table_name=METER_ALERTS_TABLE_NAME,
    ):
        # Prepare staging table
        temp_table_name = "stage_extracted_meter_alerts"
        create_temp_table_sql = f"""
            CREATE OR REPLACE TEMPORARY TABLE {temp_table_name} (
                ORG_ID VARCHAR(16777216) NOT NULL,
                DEVICE_ID VARCHAR(16777216) NOT NULL,
                NEW_ALERT_START TIMESTAMP_TZ(9) NOT NULL,
                NEW_ALERT_END TIMESTAMP_TZ(9),
                ALERT_TYPE VARCHAR(16777216) NOT NULL,
                IS_ACTIVE BOOLEAN NOT NULL,
                MATCHING_EXISTING_ALERT_ID INTEGER,
                SOURCE VARCHAR(16777216),
                unique (ORG_ID, DEVICE_ID, ALERT_TYPE, NEW_ALERT_START)
            );"""
        conn.cursor().execute(create_temp_table_sql)

        logger.info(f"Adding {len(alerts)} alerts to {temp_table_name} table.")

        # Insert extracted alerts into staging table
        insert_to_temp_table_sql = f"""
            INSERT INTO {temp_table_name} (
                org_id, device_id, new_alert_start, new_alert_end, alert_type, is_active, source
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """
        rows = [
            (
                alert.org_id,
                alert.device_id,
                alert.start_time,
                alert.end_time,
                alert.alert_type,
                alert.end_time is None,
                alert.source,
            )
            for alert in alerts
        ]
        conn.cursor().executemany(insert_to_temp_table_sql, rows)

        logger.info(f"Merging {temp_table_name} into {meter_alerts_table_name} table.")
        self._merge_alerts(conn, meter_alerts_table_name, temp_table_name)

    def exec_postprocessor(self, run_id: str, min_date: datetime, max_date: datetime):
        with self.metrics.timed_task(
            "snowflake_storage_sink.exec_postprocessor",
            tags={"org_id": self.org_id},
        ):
            conn = self.sink_config.connection()
            self._upsert_continuous_flow_alerts(conn, min_date, max_date, self.org_id)
            self._upsert_daily_usage_threshold_alerts(
                conn, min_date, max_date, self.org_id
            )
            self._upsert_account_level_daily_usage_threshold_alerts(
                conn, min_date, max_date, self.org_id
            )

    def _upsert_continuous_flow_alerts(
        self,
        conn,
        min_date: datetime,
        max_date: datetime,
        org_id: str,
        meter_alerts_table_name=METER_ALERTS_TABLE_NAME,
        readings_table_name=READINGS_TABLE_NAME,
    ):
        self._prep_continuous_flow_alerts(
            conn=conn,
            min_date=min_date,
            max_date=max_date,
            org_id=org_id,
            meter_alerts_table_name=meter_alerts_table_name,
            readings_table_name=readings_table_name,
        )
        self._merge_alerts(conn, meter_alerts_table_name, "stage_continuous_flows")

    def _prep_continuous_flow_alerts(
        self,
        conn,
        min_date: datetime,
        max_date: datetime,
        org_id: str,
        meter_alerts_table_name=METER_ALERTS_TABLE_NAME,
        readings_table_name=READINGS_TABLE_NAME,
    ):
        threshold_streak_for_continuous_flow_hours = 24
        min_date_to_process = min_date - timedelta(
            hours=2 * threshold_streak_for_continuous_flow_hours
        )
        logger.info(
            f"Detecting continuous flows of at least {threshold_streak_for_continuous_flow_hours} hours for org_id {org_id} on readings between {min_date_to_process} and {max_date}."
        )
        continuous_flow_alerts_sql = f"""
            create or replace temporary table stage_continuous_flows
            as
            with augmented_readings as
            -- Augment recent readings with data that will help us calculate leaks
            (
                select org_id
                    ,device_id
                    ,flowtime
                    ,datediff(second, lag(flowtime) over(partition by org_id, device_id order by flowtime), flowtime) as flowinterval
                    ,interval_value
                    ,register_value
                    ,coalesce(estimated::boolean, false) as estimated
                    ,case when not coalesce(estimated::boolean, false) and flowinterval = 3600 and interval_value > 0 then interval_value end as interval_value_clean
                from {readings_table_name}
                where 1=1
                and org_id = ?
                and flowtime::date >= ?
                and flowtime::date <= ?
            )
            -- select * from augmented_readings;

            -- Group readings 
            ,readings_grouped_by_flow_streak as
            (
                select
                    org_id
                    ,device_id
                    ,min(flowtime) as stime0
                    ,max(flowtime) as etime0
                    ,datediff(hour, stime0, etime0) + 1 as duration0
                from
                (
                    select
                        org_id
                        ,device_id
                        ,flowtime
                        -- When you subtract the row_number from the epoch_hour, the result remains constant as long as the data is perfectly consecutive. 
                        -- The moment there is a gap (an hour with no flow), the row_number and the epoch_hour get "out of sync," and the resulting number changes.
                        ,date_part(epoch_second, flowtime) / 3600 - row_number() over (partition by org_id, device_id order by flowtime) as streak
                    from augmented_readings
                    where interval_value_clean is not null
                )
                group by org_id, device_id, streak
            )
            --select * from readings_grouped_by_flow_streak;

            -- The LEFT JOIN (a self-join) is performing a "Gap-Bridging" or "Look-Ahead" operation. It stitches two separate leak events into one 
            -- if they are separated by exactly one hour of silence.
            -- In this step, we also filter to streaks that are long enough to be called continuous flow leaks
            ,streaks_with_bridged_gaps as
            (
                select
                    a.org_id
                    ,a.device_id
                    ,a.stime0 as stime1
                    ,ifnull(b.etime0, a.etime0) as etime1
                    ,datediff(hour, stime1, etime1) + 1 as duration1
                    
                from readings_grouped_by_flow_streak a
                left join readings_grouped_by_flow_streak b on a.org_id = b.org_id and a.device_id = b.device_id and datediff(hour, a.etime0, b.stime0) = 2
                where duration1 >= ?
            )

            -- select * from streaks_with_bridged_gaps;

            -- Handles nested or overlapping Leaks
            ,leaks_deduped as
            (
                with streaks_by_device as
                -- This sorts all detected leak intervals chronologically for each device and gives them an ID (rn).
                (
                    select *
                        ,row_number() over(partition by org_id, device_id order by stime1, etime1) as rn
                    from streaks_with_bridged_gaps
                )
                ,rec as
                -- From Gemini: 
                -- This is the recursive "brain" of the query. It iterates through the leaks one by one (1,2,3...) to see if they overlap.
                -- The Anchor (where rn = 1): It starts with the very first leak found for the device. It assigns rn2 = 1 (this rn2 acts as a Group ID).
                -- The Recursive Join (a.rn = b.rn + 1): It looks at the next row (a) and compares it to the previous results (b).
                -- The Overlap Check (b.etime1 between a.stime1 and a.etime1): * If the previous leak's end time falls inside the current leak's window, it means they overlap.
                -- The Action: If they overlap, it assigns the previous group ID (b.rn2). If they don't overlap, it starts a new group ID (a.rn).
                (
                    select *
                        ,rn as rn2
                    from streaks_by_device
                    where rn = 1
                    union all
                    select a.*
                        ,case when b.etime1 between a.stime1 and a.etime1 then b.rn2 else a.rn end
                    from streaks_by_device a
                    join rec b on a.org_id = b.org_id and a.device_id = b.device_id and a.rn = b.rn + 1
                )
                -- Once the recursion finishes, every overlapping row has the same rn2. 
                -- The query then "squashes" them together by taking the earliest start and the latest end of that specific group.
                select
                    org_id
                    ,device_id
                    ,min(stime1) as new_alert_start
                    ,max(etime1) as new_alert_end
                    ,datediff(hour, new_alert_start, new_alert_end) + 1 as duration2
                from rec
                group by org_id, device_id, rn2
            )
            -- Builds final staging table
            select l.*, 
                m.last_flowtime, 
                m.last_interval_value, 
                m.last_register_value,
                (m.last_flowtime <= l.new_alert_end) as IS_ACTIVE,
                'continuous_flow' as alert_type,
                NULL::INTEGER AS matching_existing_alert_id,
                ? as source
            from leaks_deduped l
            left join (
                SELECT 
                    ORG_ID,
                    DEVICE_ID,
                    FLOWTIME as last_flowtime,
                    INTERVAL_VALUE as last_interval_value,
                    REGISTER_VALUE as last_register_value
                FROM {readings_table_name}
                -- Only consider "clean"-like reads that would be part of a streak
                WHERE coalesce(estimated::boolean, false) = false and interval_value is not null
                -- This filters the results to only include the top 1 row per group, giving us the latest read
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY ORG_ID, DEVICE_ID 
                    ORDER BY FLOWTIME DESC
                ) = 1
            ) m on l.org_id = m.org_id and l.device_id = m.device_id
            ;
        """
        conn.cursor().execute(
            continuous_flow_alerts_sql,
            (
                org_id,
                min_date_to_process,
                max_date,
                threshold_streak_for_continuous_flow_hours,
                MeterAlertSource.CURRENT,
            ),
        )

        num_alerts_detected = (
            conn.cursor()
            .execute("select count(*) from stage_continuous_flows")
            .fetchone()[0]
        )
        logger.info(
            f"Detected {num_alerts_detected} continuous flow alerts in staging table for org_id {org_id}. Merging into {meter_alerts_table_name} table."
        )

    def _readings_stored_in_cf(
        self, conn, org_id: str, readings_table_name=READINGS_TABLE_NAME
    ) -> bool:
        """
        Return True if this org has readings and they are all stored in CF.

        All adapters normalize interval values to CF via map_reading before storing, so high
        daily usage detection (which compares against thresholds converted to CF) should only
        proceed when CF is the only unit present. Logs and returns False when there are no
        readings or an unexpected non-CF unit is found.
        """
        distinct_units = [
            row[0]
            for row in conn.cursor()
            .execute(
                f"SELECT DISTINCT interval_unit FROM {readings_table_name} WHERE org_id = ? AND interval_unit IS NOT NULL",
                (org_id,),
            )
            .fetchall()
        ]
        if not distinct_units:
            logger.info(
                f"No readings found for org_id {org_id}, skipping high daily usage alert detection."
            )
            return False

        non_cf_units = [
            u for u in distinct_units if u != GeneralMeterUnitOfMeasure.CUBIC_FEET
        ]
        if non_cf_units:
            logger.warning(
                f"Expected all interval readings for org_id {org_id} to be stored in CF, "
                f"but found unexpected unit(s): {non_cf_units}. "
                f"Skipping high daily usage alert detection."
            )
            return False

        return True

    def _upsert_daily_usage_threshold_alerts(
        self,
        conn,
        min_date: datetime,
        max_date: datetime,
        org_id: str,
        meter_alerts_table_name=METER_ALERTS_TABLE_NAME,
        readings_table_name=READINGS_TABLE_NAME,
    ):
        """
        This method detects devices that have a total daily usage above a certain threshold for at least 1 day.
        """
        daily_high_usage_threshold = self.meter_alerts.daily_high_usage_threshold
        daily_high_usage_unit = self.meter_alerts.daily_high_usage_unit

        if daily_high_usage_threshold is None or daily_high_usage_unit is None:
            logger.info(
                f"Skipping daily usage threshold alert detection for org_id {org_id} because invalid threshold configuration: daily_high_usage_threshold={daily_high_usage_threshold}, daily_high_usage_unit={daily_high_usage_unit}."
            )
            return

        if not self._readings_stored_in_cf(conn, org_id, readings_table_name):
            return

        # Convert the configured threshold from its configured unit to CF.
        converted_daily_high_daily_usage_threshold, _ = map_reading(
            daily_high_usage_threshold, daily_high_usage_unit
        )

        logger.info(
            f"Detecting high daily usage flows of at least {daily_high_usage_threshold} {daily_high_usage_unit} "
            f"({converted_daily_high_daily_usage_threshold} CF) for org_id {org_id} "
            f"on readings between {min_date} and {max_date}."
        )

        # Pad the lower bound by a day so the first local day in the window is complete
        # even though the readings filter is on UTC dates.
        query_min_date = min_date - timedelta(days=1)

        sql = f"""
            create or replace temporary table stage_daily_usage_thresholds
            as
            -- First, calculate daily usage totals for each device
            WITH readings_localized AS (
                SELECT
                    org_id,
                    device_id,
                    interval_value,
                    -- Convert to the org's timezone and keep its wall-clock time so days are the org's local calendar days
                    CONVERT_TIMEZONE(?, flowtime)::timestamp_ntz AS local_flowtime
                FROM {readings_table_name}
                WHERE 1=1
                and org_id = ?
                and flowtime::date >= ?
                and flowtime::date <= ?
            ),
            daily_usage AS (
                SELECT
                    org_id,
                    device_id,
                    MIN(date_trunc('day', local_flowtime)) AS usage_date,
                    sum(interval_value) AS total_daily_usage
                FROM readings_localized
                GROUP BY
                    org_id,
                    device_id,
                    -- Group without timezone to account for daylight savings time boundaries when the tz offset shifts
                    date_trunc('day', local_flowtime)::timestamp_ntz
            ),
            -- Create streaks of days where usage exceeds threshold by assigning a group ID to consecutive days above the threshold.
            -- The group ID is calculated by subtracting using a partition function's row number from the usage date,
            -- so it remains constant for consecutive days and changes when there is a gap.
            streaks AS (
                SELECT
                    org_id,
                    device_id,
                    usage_date,
                    total_daily_usage,
                    -- If usage > threshold, we assign a group ID by subtracting a row_number from the date
                    -- So for consecutive days 1, 2, and 3 above the threshold, you would have a group ID of "1" for all three days
                    -- If there is a gap (a day below the threshold), the row_number keeps increasing but the date jumps, so the result changes, indicating a new group
                    DATEADD('day', -ROW_NUMBER() OVER (PARTITION BY org_id, device_id ORDER BY usage_date), usage_date::timestamp_ntz) AS streak_group
                FROM daily_usage
                WHERE total_daily_usage > ? -- USAGE THRESHOLD HERE
            ),
            -- Now we group by the streak_group to get the start and end date of each streak of high usage.
            new_alerts AS (
                SELECT
                    s.org_id,
                    s.device_id,
                    min(s.usage_date) AS new_alert_start,
                    -- The alert "ends" at the start of the next day (the first day below threshold)
                    dateadd('day', 1, max(s.usage_date)) AS new_alert_end
                FROM streaks s
                GROUP BY s.org_id, s.device_id, s.streak_group
            ),
            -- Get the org-wide latest read across all devices to detect devices that have gone silent.
            -- A device whose last read is significantly older than the org max is likely not reporting,
            -- so we should close its alert rather than leaving it open indefinitely.
            org_latest_read AS (
                SELECT
                    org_id,
                    MAX(flowtime) AS max_flowtime
                FROM {readings_table_name}
                WHERE org_id = ?
                AND interval_value IS NOT NULL
                GROUP BY org_id
            ),
            -- For each device, the most recent fully elapsed day (before the day of this run) that has readings.
            -- The day of this run is always partial, so it never counts.
            latest_complete_day_with_readings AS (
                SELECT org_id, device_id, MAX(usage_date::date) AS complete_day
                FROM daily_usage
                WHERE total_daily_usage IS NOT NULL
                AND usage_date::date < ?::date
                GROUP BY org_id, device_id
            ),
            -- Finally, determine if the alert is active. An alert is inactive only if a full day with readings
            -- has occurred after the last day of its streak.
            new_alerts_with_status AS (
                SELECT
                    s.*,
                    (
                        NOT COALESCE(l.complete_day >= s.new_alert_end::date, false)
                        -- Accounts for case where device's most recent read triggered the alert, then device stopped reporting
                        AND (
                            o.max_flowtime IS NULL
                            OR m.last_flowtime >= DATEADD('day', -60, o.max_flowtime)
                        )
                    ) as IS_ACTIVE,
                    'high_daily_usage' as alert_type,
                    NULL::INTEGER AS matching_existing_alert_id,
                    ? as source
                FROM new_alerts s
                LEFT JOIN (
                    SELECT
                        ORG_ID,
                        DEVICE_ID,
                        FLOWTIME as last_flowtime,
                        INTERVAL_VALUE as last_interval_value,
                        REGISTER_VALUE as last_register_value
                    FROM {readings_table_name}
                    -- Only consider "clean"-like reads that would be part of a streak
                    WHERE interval_value is not null
                    -- This filters the results to only include the top 1 row per group, giving us the latest read
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY ORG_ID, DEVICE_ID
                        ORDER BY FLOWTIME DESC
                    ) = 1
                ) m on s.org_id = m.org_id and s.device_id = m.device_id
                LEFT JOIN org_latest_read o ON s.org_id = o.org_id
                LEFT JOIN latest_complete_day_with_readings l
                    ON s.org_id = l.org_id
                    AND s.device_id = l.device_id
            )
            select * from new_alerts_with_status
            ;
        """
        conn.cursor().execute(
            sql,
            (
                self.org_timezone.zone,
                org_id,
                query_min_date,
                max_date,
                converted_daily_high_daily_usage_threshold,
                org_id,
                max_date.date(),
                MeterAlertSource.CURRENT,
            ),
        )

        num_alerts_detected = (
            conn.cursor()
            .execute("select count(*) from stage_daily_usage_thresholds")
            .fetchone()[0]
        )
        logger.info(
            f"Detected {num_alerts_detected} daily usage threshold alerts in staging table for org_id {org_id}. Merging into {meter_alerts_table_name} table."
        )
        self._merge_alerts(
            conn,
            meter_alerts_table_name,
            "stage_daily_usage_thresholds",
        )

    def _upsert_account_level_daily_usage_threshold_alerts(
        self,
        conn,
        min_date: datetime,
        max_date: datetime,
        org_id: str,
        meter_alerts_table_name=METER_ALERTS_TABLE_NAME,
        readings_table_name=READINGS_TABLE_NAME,
    ):
        """
        Detects devices whose total daily usage exceeds a threshold configured on
        the device's account for at least 1 day.

        It mirrors _upsert_daily_usage_threshold_alerts, except the threshold is per-device
        rather than a single organization-wide value. each account can set its own threshold that applies across all devices
        The per-device thresholds are staged into a temporary table and joined to daily usage so
        each device is compared against its own threshold.
        """
        thresholds = self.meter_alerts.account_level_daily_high_usage_thresholds

        if not thresholds:
            logger.info(
                f"Skipping account-level high daily usage alert detection for org_id {org_id} "
                f"because no account thresholds are configured."
            )
            return

        if not self._readings_stored_in_cf(conn, org_id, readings_table_name):
            return

        # Convert each per-account threshold (keyed by device_id) to CF.
        threshold_cf_by_device = {}
        for device_id, t in thresholds.items():
            if t.threshold is None or t.unit is None or not device_id:
                continue
            converted_threshold, _ = map_reading(t.threshold, t.unit)
            threshold_cf_by_device[device_id] = converted_threshold

        if not threshold_cf_by_device:
            logger.info(
                f"No valid account thresholds after conversion for org_id {org_id}, "
                f"skipping account-level high daily usage alert detection."
            )
            return

        logger.info(
            f"Detecting high daily usage above per-account thresholds for "
            f"{len(threshold_cf_by_device)} device(s) for org_id {org_id} "
            f"on readings between {min_date} and {max_date}."
        )

        # Stage the per-device thresholds so we can join them to daily usage in SQL.
        threshold_stage_table = "stage_account_high_usage_thresholds"
        conn.cursor().execute(f"""
            CREATE OR REPLACE TEMPORARY TABLE {threshold_stage_table} (
                ORG_ID VARCHAR(16777216) NOT NULL,
                DEVICE_ID VARCHAR(16777216) NOT NULL,
                THRESHOLD_CF FLOAT NOT NULL,
                unique (ORG_ID, DEVICE_ID)
            );""")
        conn.cursor().executemany(
            f"INSERT INTO {threshold_stage_table} (org_id, device_id, threshold_cf) VALUES (?, ?, ?)",
            [
                (org_id, device_id, threshold_cf)
                for device_id, threshold_cf in threshold_cf_by_device.items()
            ],
        )

        # Pad the lower bound by a day so the first local day in the window is complete
        # even though the readings filter is on UTC dates.
        query_min_date = min_date - timedelta(days=1)

        sql = f"""
            create or replace temporary table stage_high_daily_usage_for_account
            as
            -- First, calculate daily usage totals for each device
            WITH readings_localized AS (
                SELECT
                    org_id,
                    device_id,
                    interval_value,
                    -- Convert to the org's timezone and keep its wall-clock time so days are the org's local calendar days
                    CONVERT_TIMEZONE(?, flowtime)::timestamp_ntz AS local_flowtime
                FROM {readings_table_name}
                WHERE 1=1
                and org_id = ?
                and flowtime::date >= ?
                and flowtime::date <= ?
            ),
            daily_usage AS (
                SELECT
                    org_id,
                    device_id,
                    MIN(date_trunc('day', local_flowtime)) AS usage_date,
                    sum(interval_value) AS total_daily_usage
                FROM readings_localized
                GROUP BY
                    org_id,
                    device_id,
                    -- Group without timezone to account for daylight savings time boundaries when the tz offset shifts
                    date_trunc('day', local_flowtime)::timestamp_ntz
            ),
            -- Create streaks of days where usage exceeds the device's account threshold by assigning
            -- a group ID to consecutive days above the threshold.
            -- The group ID is calculated by subtracting a partition function's row number from the usage date,
            -- so it remains constant for consecutive days and changes when there is a gap.
            streaks AS (
                SELECT
                    du.org_id,
                    du.device_id,
                    du.usage_date,
                    du.total_daily_usage,
                    -- If usage > threshold, we assign a group ID by subtracting a row_number from the date
                    -- So for consecutive days 1, 2, and 3 above the threshold, you would have a group ID of "1" for all three days
                    -- If there is a gap (a day below the threshold), the row_number keeps increasing but the date jumps, so the result changes, indicating a new group
                    DATEADD('day', -ROW_NUMBER() OVER (PARTITION BY du.org_id, du.device_id ORDER BY du.usage_date), du.usage_date::timestamp_ntz) AS streak_group
                FROM daily_usage du
                -- Join each device to its own account threshold
                JOIN {threshold_stage_table} t
                    ON t.org_id = du.org_id AND t.device_id = du.device_id
                WHERE du.total_daily_usage > t.threshold_cf -- PER-DEVICE USAGE THRESHOLD HERE
            ),
            -- Now we group by the streak_group to get the start and end date of each streak of high usage.
            new_alerts AS (
                SELECT
                    s.org_id,
                    s.device_id,
                    min(s.usage_date) AS new_alert_start,
                    -- The alert "ends" at the start of the next day (the first day below threshold)
                    dateadd('day', 1, max(s.usage_date)) AS new_alert_end
                FROM streaks s
                GROUP BY s.org_id, s.device_id, s.streak_group
            ),
            -- Get the org-wide latest read across all devices to detect devices that have gone silent.
            -- A device whose last read is significantly older than the org max is likely not reporting,
            -- so we should close its alert rather than leaving it open indefinitely.
            org_latest_read AS (
                SELECT
                    org_id,
                    MAX(flowtime) AS max_flowtime
                FROM {readings_table_name}
                WHERE org_id = ?
                AND interval_value IS NOT NULL
                GROUP BY org_id
            ),
            -- For each device, the most recent fully elapsed day (before the day of this run) that has readings.
            -- The day of this run is always partial, so it never counts.
            latest_complete_day_with_readings AS (
                SELECT org_id, device_id, MAX(usage_date::date) AS complete_day
                FROM daily_usage
                WHERE total_daily_usage IS NOT NULL
                AND usage_date::date < ?::date
                GROUP BY org_id, device_id
            ),
            -- Finally, determine if the alert is active. An alert is inactive only if a full day with readings
            -- has occurred after the last day of its streak.
            new_alerts_with_status AS (
                SELECT
                    s.*,
                    (
                        NOT COALESCE(l.complete_day >= s.new_alert_end::date, false)
                        -- Accounts for case where device's most recent read triggered the alert, then device stopped reporting
                        AND (
                            o.max_flowtime IS NULL
                            OR m.last_flowtime >= DATEADD('day', -60, o.max_flowtime)
                        )
                    ) as IS_ACTIVE,
                    'high_daily_usage_for_contact_person' as alert_type,
                    NULL::INTEGER AS matching_existing_alert_id,
                    ? as source
                FROM new_alerts s
                LEFT JOIN (
                    SELECT
                        ORG_ID,
                        DEVICE_ID,
                        FLOWTIME as last_flowtime,
                        INTERVAL_VALUE as last_interval_value,
                        REGISTER_VALUE as last_register_value
                    FROM {readings_table_name}
                    -- Only consider "clean"-like reads that would be part of a streak
                    WHERE interval_value is not null
                    -- This filters the results to only include the top 1 row per group, giving us the latest read
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY ORG_ID, DEVICE_ID
                        ORDER BY FLOWTIME DESC
                    ) = 1
                ) m on s.org_id = m.org_id and s.device_id = m.device_id
                LEFT JOIN org_latest_read o ON s.org_id = o.org_id
                LEFT JOIN latest_complete_day_with_readings l
                    ON s.org_id = l.org_id
                    AND s.device_id = l.device_id
            )
            select * from new_alerts_with_status
            ;
        """
        conn.cursor().execute(
            sql,
            (
                self.org_timezone.zone,
                org_id,
                query_min_date,
                max_date,
                org_id,
                max_date.date(),
                MeterAlertSource.CURRENT,
            ),
        )

        num_alerts_detected = (
            conn.cursor()
            .execute("select count(*) from stage_high_daily_usage_for_account")
            .fetchone()[0]
        )
        logger.info(
            f"Detected {num_alerts_detected} account-level high daily usage alerts in staging table for org_id {org_id}. Merging into {meter_alerts_table_name} table."
        )
        self._merge_alerts(
            conn,
            meter_alerts_table_name,
            "stage_high_daily_usage_for_account",
        )

    def _merge_alerts(self, conn, meter_alerts_table_name: str, stage_table_name: str):
        """
        This is the canonical method for updating the meter alerts table with new alerts. The method expects
        a staging table that contains the incoming alerts and follows these rules:

        1. Adheres to the table schema expected by the SQL queries below
        2. Contains zero overlapping alerts, i.e. all alerts for a given device+alert_type+... end strictly before the next begins.
        """
        # Set the matching_existing_alert_id on every incoming alert that we can match to an existing alert
        # This will later be used to update existing alerts in the meter alerts table
        # We begin with this step because it makes it easier to handle the case when many incoming alerts match a single existing alert
        assign_sql = f"""
            UPDATE {stage_table_name} stage
            SET matching_existing_alert_id = match.existing_id
            FROM (
                SELECT
                    stage.org_id,
                    stage.device_id,
                    stage.alert_type,
                    stage.source,
                    stage.new_alert_start,
                    existing.id AS existing_id
                FROM {stage_table_name} stage
                JOIN {meter_alerts_table_name} existing
                    ON  existing.org_id     = stage.org_id
                    AND existing.device_id  = stage.device_id
                    AND existing.alert_type = stage.alert_type
                    AND (
                            -- The incoming alert matches an existing inactive alert
                           (existing.start_time BETWEEN stage.new_alert_start AND stage.new_alert_end)
                        OR (existing.end_time   BETWEEN stage.new_alert_start AND stage.new_alert_end)
                        OR (stage.new_alert_start BETWEEN existing.start_time AND existing.end_time)
                        -- The incoming alert matches an existing active alert
                        OR (existing.end_time IS NULL AND existing.start_time <= stage.new_alert_end)
                        OR (existing.end_time IS NULL AND stage.is_active)
                    )
                -- This handles the case when multiple incoming alerts match an existing alert. Only the first incoming alert is matched.
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY existing.id
                    ORDER BY stage.new_alert_start ASC
                ) = 1
            ) match
            WHERE stage.org_id          = match.org_id
              AND stage.device_id       = match.device_id
              AND stage.alert_type      = match.alert_type
              AND stage.source          = match.source
              AND stage.new_alert_start = match.new_alert_start
              ;
        """
        conn.cursor().execute(assign_sql)

        # Now we're ready to do the MERGE into the meter alerts table. Join on the ID we made above.
        merge_sql = f"""
            MERGE INTO {meter_alerts_table_name} existing
            USING {stage_table_name} stage
            ON existing.id = stage.matching_existing_alert_id
            -- existing alert is closed and the incoming alert doesn't extend past its end, e.g. reprocessing
            -- a narrow range inside it. Keep the end time.
            WHEN MATCHED AND existing.end_time IS NOT NULL AND stage.new_alert_end <= existing.end_time THEN UPDATE SET
                existing.start_time = LEAST(existing.start_time, stage.new_alert_start)
            -- still active
            WHEN MATCHED AND stage.is_active = true THEN UPDATE SET
                existing.start_time = LEAST(existing.start_time, stage.new_alert_start),
                existing.end_time = null
            -- not active
            WHEN MATCHED THEN UPDATE SET
                existing.start_time = LEAST(existing.start_time, stage.new_alert_start),
                existing.end_time = stage.new_alert_end
            -- new alert
            WHEN NOT MATCHED THEN INSERT
                    (org_id, device_id, start_time, end_time, alert_type, source)
                VALUES
                    (stage.org_id, stage.device_id, stage.new_alert_start, case when stage.is_active then null else stage.new_alert_end end, stage.alert_type, stage.source)
                ;
        """
        conn.cursor().execute(merge_sql)

    def _meter_tuple(self, meter: GeneralMeter, row_active_from: datetime):
        result = [
            meter.org_id,
            meter.device_id,
            meter.account_id,
            meter.location_id,
            meter.meter_id,
            meter.endpoint_id,
            meter.meter_install_date,
            meter.meter_size,
            meter.meter_manufacturer,
            meter.multiplier,
            meter.location_address,
            meter.location_city,
            meter.location_state,
            meter.location_zip,
            row_active_from,
        ]
        return tuple(result)

    def _upsert_reads(
        self, reads: List[GeneralMeterRead], conn, table_name=READINGS_TABLE_NAME
    ):
        oldest_flowtime = self._verify_no_duplicate_reads_and_return_oldest_flowtime(
            reads
        )

        temp_table_name = f"temp_{table_name}"
        create_temp_table_sql = (
            f"CREATE OR REPLACE TEMPORARY TABLE {temp_table_name} LIKE {table_name};"
        )
        conn.cursor().execute(create_temp_table_sql)

        insert_to_temp_table_sql = f"""
            INSERT INTO {temp_table_name} (
                org_id, device_id, account_id, location_id, flowtime, 
                register_value, register_unit, interval_value, interval_unit,
                battery, install_date, connection, estimated
            ) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        rows = [self._meter_read_tuple(m) for m in reads]
        conn.cursor().executemany(insert_to_temp_table_sql, rows)

        merge_sql = f"""
            MERGE INTO {table_name} AS target
            USING (
                -- Use GROUP BY to ensure there are no duplicate rows before merge
                SELECT org_id, device_id, flowtime, 
                    max(account_id) as account_id, max(location_id) as location_id, 
                    max(register_value) as register_value, max(register_unit) as register_unit,
                    max(interval_value) as interval_value, max(interval_unit) as interval_unit,
                    max(battery) as battery, max(install_date) as install_date,
                    max(connection) as connection, max(estimated) as estimated
                FROM {temp_table_name}
                GROUP BY org_id, device_id, flowtime
            ) AS source
            ON source.org_id = target.org_id 
                AND source.device_id = target.device_id
                AND source.flowtime = target.flowtime
            WHEN MATCHED THEN
                UPDATE SET
                    target.account_id = source.account_id,
                    target.location_id = source.location_id,
                    target.register_value = source.register_value,
                    target.register_unit = source.register_unit,
                    target.interval_value = source.interval_value,
                    target.interval_unit = source.interval_unit,
                    target.battery = source.battery,
                    target.install_date = source.install_date,
                    target.connection = source.connection,
                    target.estimated = source.estimated
            WHEN NOT MATCHED THEN
                INSERT (org_id, device_id, account_id, location_id, flowtime, 
                        register_value, register_unit, interval_value, interval_unit, battery, install_date, connection, estimated) 
                    VALUES (source.org_id, source.device_id, source.account_id, source.location_id, source.flowtime, 
                            source.register_value, source.register_unit, source.interval_value, source.interval_unit,
                            source.battery, source.install_date, source.connection, source.estimated)
        """
        conn.cursor().execute(merge_sql)
        if oldest_flowtime is not None:
            self.metrics.gauge(
                "snowflake_storage_sink.oldest_flowtime_stored",
                seconds_since(oldest_flowtime),
                unit="Seconds",
                tags={"org_id": self.org_id},
            )

    def _meter_read_tuple(self, read: GeneralMeterRead):
        result = [
            read.org_id,
            read.device_id,
            read.account_id,
            read.location_id,
            read.flowtime,
            read.register_value,
            read.register_unit,
            read.interval_value,
            read.interval_unit,
            read.battery,
            read.install_date,
            read.connection,
            read.estimated,
        ]
        return tuple(result)

    def _verify_no_duplicate_meters(self, meters: List[GeneralMeter]):
        seen = set()
        for meter in meters:
            key = (meter.org_id, meter.device_id)
            if key in seen:
                raise ValueError(
                    f"Encountered duplicate meter in data for Snowflake: {key}"
                )
            seen.add(key)

    def _verify_no_duplicate_reads_and_return_oldest_flowtime(
        self, reads: List[GeneralMeterRead]
    ):
        seen = set()
        oldest_flowtime = None
        for read in reads:
            key = (read.org_id, read.device_id, read.flowtime)
            if key in seen:
                raise ValueError(
                    f"Encountered duplicate read in data for Snowflake: {key}"
                )
            seen.add(key)
            if oldest_flowtime is None or read.flowtime > oldest_flowtime:
                oldest_flowtime = read.flowtime
        return oldest_flowtime

    def _verify_no_duplicate_alerts(self, alerts: List[GeneralMeterAlert]):
        seen = set()
        for alert in alerts:
            key = (alert.org_id, alert.device_id, alert.alert_type, alert.start_time)
            if key in seen:
                raise ValueError(
                    f"Encountered duplicate alert in data for Snowflake: {key}"
                )
            seen.add(key)

    def _verify_alerts_have_required_fields(self, alerts: List[GeneralMeterAlert]):
        for alert in alerts:
            # Fields used to match incoming alerts during upsert must not be null, else we risk duplicates
            for field in ("org_id", "device_id", "alert_type", "start_time", "source"):
                if getattr(alert, field) is None:
                    raise ValueError(
                        f"Alert matching field '{field}' is None, which would cause upsert matching to silently fail: {alert}"
                    )

    def calculate_end_of_backfill_range(
        self, org_id: str, min_date: datetime, max_date: datetime
    ) -> datetime:
        """
        Find the end day of the range we should backfill. Try to automatically calculate
        the oldest day in the range that we've already backfilled.

        org_id: organization's ID
        min_date: earliest possible date that we might backfill
        max_date: oldest possible date that we might backfill
        """
        conn = self.sink_config.connection()

        # Calculate nth percentile of number of readings per day
        # We will use that as a threshold for what we consider "already backfilled"
        percentile_query = """
        SELECT PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY num_readings) AS nth_percentile
        FROM (
            SELECT count(*) as num_readings 
            FROM readings WHERE org_id = ? AND flowtime > ? AND flowtime < ? 
            GROUP BY date(flowtime)
        )
        """
        percentile_result = conn.cursor().execute(
            percentile_query, (org_id, min_date, max_date)
        )
        percentile_rows = [i for i in percentile_result]
        # The percentile is None when there are no readings in the range (no rows
        # to take a percentile of), in which case there's nothing already backfilled.
        if len(percentile_rows) != 1 or percentile_rows[0][0] is None:
            logger.info(
                f"No readings found for {org_id} between {min_date} and {max_date}; "
                "treating backfill threshold as 0"
            )
            threshold = 0
        else:
            threshold = float(percentile_rows[0][0])

        # Lower threshold by x% to allow dates with legitimately lower volume to be considered backfilled
        threshold = 0.5 * threshold

        # Find the oldest day in the range that we've already backfilled
        query = """
        SELECT MIN(flow_date) from (
            SELECT DATE(flowtime) as flow_date 
            FROM readings 
            WHERE org_id = ? AND flowtime > ? AND flowtime < ?
            GROUP BY DATE(flowtime)
            HAVING COUNT(*) > ?
        ) 
        """
        result = conn.cursor().execute(
            query,
            (
                org_id,
                min_date,
                max_date,
                threshold,
            ),
        )
        rows = [i for i in result]
        if rows is None or len(rows) != 1 or rows[0][0] is None:
            return max_date

        result = rows[0][0]
        return datetime.combine(result, time(0, 0))


class SnowflakeMetersUniqueByDeviceIdCheck(BaseAMIDataQualityCheck):
    """
    Assert that meters are unique by org_id and device_id when their row_active_until is null.
    """

    def __init__(
        self,
        connection,
        meter_table_name: str = METERS_TABLE_NAME,
    ):
        self.connection = connection
        self.meter_table_name = meter_table_name

    def name(self) -> str:
        return "snowflake-meters-unique-by-device-id"

    def notify_on_failure(self) -> bool:
        return True

    def check(self) -> bool:
        """
        Run the check.

        :return: True if check passes, else False.
        """
        sql = f"""
            SELECT distinct(deduped.device_id)
            FROM (
                SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY org_id, device_id
                    ORDER BY row_active_from
                ) AS row_num
                FROM {self.meter_table_name}
                WHERE row_active_until is null
            ) as deduped
            WHERE row_num > 1
            """
        logger.info("Running meter uniqueness check")
        result = self.connection.cursor().execute(sql).fetchall()
        row_count = len(result)
        logger.info(f"Found {row_count} non-unique meters. First 10: {result[:10]}")
        return row_count == 0


class SnowflakeReadingsUniqueByDeviceIdAndFlowtimeCheck(BaseAMIDataQualityCheck):
    """
    Assert that readings are unique by org_id, device_id, and flowtime.
    """

    def __init__(
        self,
        connection,
        readings_table_name: str = READINGS_TABLE_NAME,
    ):
        super().__init__(connection)
        self.readings_table_name = readings_table_name

    def name(self) -> str:
        return "snowflake-readings-unique-by-device-id-and-flowtime"

    def notify_on_failure(self) -> bool:
        return True

    def check(self) -> bool:
        sql = f"""
            SELECT org_id, device_id, flowtime
            FROM (
                SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY org_id, device_id, flowtime
                    ORDER BY interval_value, register_value
                ) AS row_num
                FROM {self.readings_table_name}
            ) as deduped
            WHERE row_num > 1
            """
        logger.info("Running readings uniqueness check")
        result = self.connection.cursor().execute(sql).fetchall()
        row_count = len(result)
        logger.info(f"Found non-unique readings. First 10: {result[:10]}")
        return row_count == 0


class SnowflakeReadingsHaveNoDataGapsCheck(BaseAMIDataQualityCheck):
    """
    For each org, report days of readings data that fall below the org's normal amount of daily readings.
    """

    def __init__(
        self,
        connection,
        readings_table_name: str = READINGS_TABLE_NAME,
    ):
        super().__init__(connection)
        self.readings_table_name = readings_table_name

    def name(self) -> str:
        return "snowflake-readings-have-no-data-gaps"

    def notify_on_failure(self) -> bool:
        """
        Gaps are occasionally caused by the source, which we can't control, so we just log the gaps
        and we don't notify.
        """
        return False

    def check(self) -> bool:
        threshold_percentile = 0.99
        percent_of_threshold_before_reporting_gap = 0.7
        month_window_size = 2

        # Generate every day between org's min and max flowtime and report row counts that are below threshold
        # Threshold is calculated by finding Nth percentile of row counts for preceeding and following X months
        sql = f"""
            WITH daily_counts AS (
                SELECT
                    org_id,
                    TO_DATE (flowtime) AS day,
                    COUNT(*) AS row_count
                FROM
                    {self.readings_table_name}
                GROUP BY
                    org_id,
                    day
            ),
            org_ranges AS (
                SELECT
                    org_id,
                    MIN(TO_DATE (flowtime)) AS min_day,
                    MAX(TO_DATE (flowtime)) - INTERVAL '2 DAY' AS max_day
                FROM
                    {self.readings_table_name}
                GROUP BY
                    org_id
            ),
            calendar as (
                select r.org_id, r.min_day, r.max_day, c.generated_date
                from org_ranges r
                cross join (
                        select -1 + row_number() over(order by 0) as i, start_date + i as generated_date 
                            from (select MIN(TO_DATE (flowtime)) AS start_date, MAX(TO_DATE (flowtime)) AS end_date from {self.readings_table_name})
                            join table(generator(rowcount => 10000 )) x
                            qualify i < 1 + end_date - start_date
                    ) c
                    where c.generated_date between r.min_day and r.max_day
                    order by org_id, generated_date 
            ),
            filled AS (
                SELECT
                    c.org_id,
                    c.generated_date as day,
                    COALESCE(d.row_count, 0) AS row_count
                FROM
                    calendar AS c
                    LEFT JOIN daily_counts AS d ON c.org_id = d.org_id
                    AND c.generated_date = d.day
            ),
            baselines AS (
                SELECT
                    f1.org_id,
                    f1.day,
                    PERCENTILE_CONT({threshold_percentile}) WITHIN GROUP (
                    ORDER BY
                        f2.row_count
                    ) AS local_threshold
                FROM
                    filled AS f1
                    JOIN filled AS f2 ON f1.org_id = f2.org_id
                    AND f2.day BETWEEN DATEADD (MONTH, -{month_window_size}, f1.day)
                    AND DATEADD (MONTH, {month_window_size}, f1.day)
                    AND f2.day <> f1.day
                GROUP BY
                    f1.org_id,
                    f1.day
            )
            SELECT
                f.org_id,
                f.day,
                f.row_count,
                b.local_threshold,
                CAST(f.row_count AS FLOAT) / NULLIF(b.local_threshold, 0) AS pct_of_local
            FROM filled AS f
            JOIN baselines AS b ON f.org_id = b.org_id
                AND f.day = b.day
            WHERE
                f.row_count = 0
                OR f.row_count < b.local_threshold * {percent_of_threshold_before_reporting_gap}
            ORDER BY f.org_id, f.day
            ;
            """
        logger.info(
            f"Running readings gap check on table {self.readings_table_name}. Will report counts below {percent_of_threshold_before_reporting_gap} * {threshold_percentile}th percentile of surrounding {month_window_size * 2} months"
        )
        result = self.connection.cursor().execute(sql).fetchall()
        count = 0
        for row in result:
            # Example row: ('my_org', datetime.date(2025, 8, 25), 100448, Decimal('299104.800'), 0.335828779745427)
            count += 1
            org_id = row[0]
            date = row[1]
            number_of_rows = row[2]
            local_threshold = row[3]
            logger.info(
                f"Org {org_id} has {number_of_rows} rows on {date}. Reporting threshold is {float(local_threshold) * float(percent_of_threshold_before_reporting_gap)}."
            )
        return count == 0
