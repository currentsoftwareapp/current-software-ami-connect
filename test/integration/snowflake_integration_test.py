"""
Run integration test for snowflake queries.

Does not run with CI, you must run this manually.
Assumes configuration is set up with an adapter that uses a Snowflake sink.
Connects to production Snowflake.

Usage:
    python -m test.integration.snowflake_integration_test

"""

import datetime
import json
import pytz
import unittest

from amiadapters.adapters.aclara import AclaraBaseTableLoader, AclaraMeterAndRead
from amiadapters.adapters.subeca import (
    RawAccountsLoader,
    RawLatestReadingLoader,
    RawUsageLoader,
    SubecaAccount,
    SubecaReading,
)
from amiadapters.configuration.env import set_global_aws_profile, set_global_aws_region
from amiadapters.config import AMIAdapterConfiguration
from amiadapters.configuration.models import (
    AccountHighUsageThreshold,
    MeterAlertConfiguration,
)
from amiadapters.models import (
    DataclassJSONEncoder,
    GeneralMeter,
    GeneralMeterRead,
    GeneralMeterAlert,
    GeneralMeterUnitOfMeasure,
)
from amiadapters.outputs.base import ExtractOutput
from amiadapters.storage.snowflake import (
    RawSnowflakeLoader,
    SnowflakeStorageSink,
    SnowflakeMetersUniqueByDeviceIdCheck,
    SnowflakeReadingsUniqueByDeviceIdAndFlowtimeCheck,
)


class BaseSnowflakeIntegrationTestCase(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        set_global_aws_profile()
        set_global_aws_region()
        cls.config = AMIAdapterConfiguration.from_database()
        # Hack! Pick an adapter out of the config so we can create a connection to Snowflake.
        adapter = cls.config.adapters()[0]
        cls.snowflake_sink = adapter.storage_sinks[0]
        assert isinstance(cls.snowflake_sink, SnowflakeStorageSink)
        # Hardcode meter alert configuration instead of reading from external database
        cls.snowflake_sink.meter_alerts = MeterAlertConfiguration(
            daily_high_usage_threshold=10,
            daily_high_usage_unit="CF",
        )
        cls.snowflake_sink.org_timezone = pytz.UTC
        cls.test_meters_table = "meters_int_test"
        cls.test_readings_table = "readings_int_test"
        cls.test_meter_alerts_table = "meter_alerts_int_test"
        cls.conn = cls.snowflake_sink.sink_config.connection()
        cls.cs = cls.conn.cursor()
        # This fixes an issue for these tests where tz offsets in Snowflake are set to America/Los_Angeles
        # even though the python datetime has tzinfo=UTC. The issue doesn't seem to affect production,
        # but as of now we don't know why!
        cls.cs.execute("ALTER SESSION SET TIMEZONE = 'UTC'")
        cls.cs.execute("ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = 'TIMESTAMP_TZ'")

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()

    def _create_meter(
        self, org_id="org1", device_id="device1", endpoint_id="130615549"
    ) -> GeneralMeter:
        return GeneralMeter(
            org_id=org_id,
            device_id=device_id,
            account_id="303022",
            location_id="303022",
            meter_id="1470158170",
            endpoint_id=endpoint_id,
            meter_install_date=datetime.datetime(
                2016, 1, 1, 23, 59, tzinfo=pytz.timezone("Europe/Rome")
            ),
            meter_size="0.625",
            meter_manufacturer="BADGER",
            multiplier=1,
            location_address="5391 E. MYSTREET",
            location_city="Apple",
            location_state="CA",
            location_zip="93727",
        )

    def _create_read(
        self,
        device_id: str = "dev1",
        account_id: str = "acct1",
        location_id: str = "loc1",
        estimated: int = 0,
        interval_value: float = 10.0,
        register_value: float = 100.0,
        flowtime: datetime = datetime.datetime(2024, 1, 1, 0, 0, tzinfo=pytz.UTC),
    ) -> GeneralMeterRead:
        return GeneralMeterRead(
            org_id="org1",
            device_id=device_id,
            account_id=account_id,
            location_id=location_id,
            flowtime=flowtime,
            register_value=register_value,
            register_unit=GeneralMeterUnitOfMeasure.CUBIC_FEET,
            interval_value=interval_value,
            interval_unit=GeneralMeterUnitOfMeasure.CUBIC_FEET,
            battery="good",
            install_date=None,
            connection=None,
            estimated=estimated,
        )

    def _assert_num_rows(self, table_name: str, expected_number_of_rows: int):
        self.cs.execute(f"SELECT COUNT(*) FROM {table_name}")
        result = self.cs.fetchone()[0]
        self.assertEqual(result, expected_number_of_rows)

    def _use_org_timezone(self, tz_name: str):
        self.snowflake_sink.org_timezone = pytz.timezone(tz_name)
        self.addCleanup(setattr, self.snowflake_sink, "org_timezone", pytz.UTC)

    def _insert_reads_at(self, device_id: str, flowtimes_and_values):
        self.snowflake_sink._upsert_reads(
            [
                self._create_read(
                    device_id=device_id, flowtime=flowtime, interval_value=value
                )
                for flowtime, value in flowtimes_and_values
            ],
            self.conn,
            table_name=self.test_readings_table,
        )

    def _insert_reading_streak(
        self,
        device_id: str,
        start_time: datetime,
        hours: int,
        value: float,
        insert_leading_zero: bool = True,
    ):
        """
        Helper to create consecutive hourly readings.
        """
        readings = []
        if insert_leading_zero:
            # Start with a "zero" reading before the streak to ensure it starts at the correct time.
            # Otherwise our model does not consider the first read to be "clean", given that it did not occur one hour after the previous read.
            readings.append(
                self._create_read(
                    device_id=device_id,
                    flowtime=start_time - datetime.timedelta(hours=1),
                    interval_value=0,
                    estimated=0,
                )
            )
        # Add a read for every hour in the streak
        for i in range(hours):
            flowtime = start_time + datetime.timedelta(hours=i)
            # We use the GeneralMeterRead model to ensure compatibility with your existing schema
            read = self._create_read(
                device_id=device_id,
                flowtime=flowtime,
                interval_value=value,
                estimated=0,
            )
            readings.append(read)

        self.snowflake_sink._upsert_reads(
            readings, self.conn, table_name=self.test_readings_table
        )


class TestSnowflakeUpserts(BaseSnowflakeIntegrationTestCase):

    def setUp(self):
        self.row_active_from = datetime.datetime.now(tz=pytz.UTC)
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_meters_table} LIKE meters;"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_readings_table} LIKE readings;"
        )

    def test_upsert_meters_does_not_insert_or_update_on_duplicate(self):
        self._assert_num_rows(self.test_meters_table, 0)

        meter = self._create_meter(device_id="device1")
        self.snowflake_sink._upsert_meters(
            [meter],
            self.conn,
            row_active_from=self.row_active_from,
            table_name=self.test_meters_table,
        )

        self._assert_num_rows(self.test_meters_table, 1)

        self.snowflake_sink._upsert_meters(
            [meter], self.conn, table_name=self.test_meters_table
        )

        self._assert_num_rows(self.test_meters_table, 1)
        self.cs.execute(f"SELECT * FROM {self.test_meters_table}")
        result = self.cs.fetchone()
        self.assertEqual(result[-2], self.row_active_from)
        self.assertIsNone(result[-1])

    def test_upsert_meters_inserts_when_non_matched_row_introduced(self):
        self._assert_num_rows(self.test_meters_table, 0)

        meter1 = self._create_meter(device_id="device1")
        self.snowflake_sink._upsert_meters(
            [meter1],
            self.conn,
            row_active_from=self.row_active_from,
            table_name=self.test_meters_table,
        )

        meter2 = self._create_meter(device_id="device2")
        meter3 = self._create_meter(device_id="device1", org_id="org2")
        self.snowflake_sink._upsert_meters(
            [meter2, meter3],
            self.conn,
            row_active_from=self.row_active_from,
            table_name=self.test_meters_table,
        )

        self._assert_num_rows(self.test_meters_table, 3)

    def test_upsert_meters_updates_when_matched_row_has_new_value(self):
        self._assert_num_rows(self.test_meters_table, 0)

        meter = self._create_meter(device_id="device1", endpoint_id="130615549")
        self.snowflake_sink._upsert_meters(
            [meter],
            self.conn,
            row_active_from=self.row_active_from,
            table_name=self.test_meters_table,
        )

        updated_meter = self._create_meter(device_id="device1", endpoint_id="9090909")
        self.snowflake_sink._upsert_meters(
            [updated_meter],
            self.conn,
            row_active_from=self.row_active_from,
            table_name=self.test_meters_table,
        )

        self._assert_num_rows(self.test_meters_table, 2)
        self.cs.execute(
            f"SELECT COUNT(*) FROM {self.test_meters_table} WHERE row_active_until IS NULL"
        )
        self.assertEqual(self.cs.fetchone()[0], 1)

    def test_upsert_reads_inserts_new_reads(self):
        self._assert_num_rows(self.test_readings_table, 0)
        self.snowflake_sink._upsert_reads(
            [self._create_read()], self.conn, table_name=self.test_readings_table
        )
        self._assert_num_rows(self.test_readings_table, 1)

    def test_upsert_reads_updates_existing_read(self):
        self._assert_num_rows(self.test_readings_table, 0)
        read_initial = self._create_read()
        self.snowflake_sink._upsert_reads(
            [read_initial], self.conn, table_name=self.test_readings_table
        )

        read_updated = self._create_read(
            account_id="acct2", location_id="loc2", estimated=1
        )

        self.snowflake_sink._upsert_reads(
            [read_updated], self.conn, table_name=self.test_readings_table
        )

        self.cs.execute(
            f"SELECT account_id, location_id, register_value, estimated FROM {self.test_readings_table}"
        )
        rows = self.cs.fetchall()
        self.assertEqual(len(rows), 1)
        updated_row = rows[0]
        self.assertEqual(updated_row[0], "acct2")  # account_id
        self.assertEqual(updated_row[1], "loc2")  # location_id
        self.assertEqual(updated_row[2], 100.0)  # register_value
        self.assertEqual(updated_row[3], 1)  # estimated

    def test_upsert_reads_inserts_new_row_when_not_matched(self):
        self._assert_num_rows(self.test_readings_table, 0)

        read_initial = self._create_read()
        self.snowflake_sink._upsert_reads(
            [read_initial], self.conn, table_name=self.test_readings_table
        )

        new_read = self._create_read(device_id="other")
        self.snowflake_sink._upsert_reads(
            [new_read], self.conn, table_name=self.test_readings_table
        )

        self._assert_num_rows(self.test_readings_table, 2)


class TestSnowflakeDailyUsageThresholdAlerts(BaseSnowflakeIntegrationTestCase):

    def setUp(self):
        self.row_active_from = datetime.datetime.now(tz=pytz.UTC)
        self.now = datetime.datetime(2024, 1, 10, 12, 0, tzinfo=pytz.UTC)
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_meters_table} LIKE meters;"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_readings_table} LIKE readings;"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_meter_alerts_table} LIKE meter_alerts;"
        )

    def test_alert_triggers_on_high_daily_usage_then_sets_inactive(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_id = "high_usage_device"
        # Two days of high usage to create a 48 hour streak followed by 1 day of low usage.
        start_streak = self.now - datetime.timedelta(days=7)
        self._insert_reading_streak(device_id, start_streak, 24 * 2, 100)
        self._insert_reading_streak(
            device_id, start_streak + datetime.timedelta(days=2), 24, 0.1
        )

        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            start_streak - datetime.timedelta(days=1),
            self.now,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT alert_type, start_time, end_time, source FROM {self.test_meter_alerts_table}"
        )
        alert = self.cs.fetchone()
        self.assertEqual(alert[0], "high_daily_usage")
        self.assertEqual(
            alert[1], start_streak.replace(hour=0, minute=0, second=0, microsecond=0)
        )  # START_TIME should match the start of the streak
        self.assertEqual(
            alert[2],
            start_streak.replace(hour=0, minute=0, second=0, microsecond=0)
            + datetime.timedelta(days=3),
        )  # IS_ACTIVE should be false, so end_time should be populated
        self.assertEqual(alert[3], "Current")

    def test_alert_triggers_on_high_daily_usage_and_sets_as_active(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_id = "high_usage_device"
        # Two days of high usage to create a 48 hour streak, no low usage after, status should be active
        start_streak = self.now - datetime.timedelta(days=7)
        self._insert_reading_streak(device_id, start_streak, 24 * 2, 100)

        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            start_streak - datetime.timedelta(days=1),
            self.now,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT alert_type, start_time, end_time FROM {self.test_meter_alerts_table}"
        )
        alert = self.cs.fetchone()
        self.assertEqual(alert[0], "high_daily_usage")
        self.assertEqual(
            alert[1], start_streak.replace(hour=0, minute=0, second=0, microsecond=0)
        )  # START_TIME should match the start of the streak
        self.assertIsNone(
            alert[2]
        )  # IS_ACTIVE should be true, so end_time should be NULL

    def test_alert_closes_when_device_has_gone_silent_relative_to_org(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        silent_device = "silent_device"
        active_device = "active_device"

        # silent_device had a single high-usage read 120 days ago and nothing since.
        # active_device has recent reads, pushing the org-wide max flowtime to now.
        # The silent device's last read is 120 days older than the org max — beyond the
        # staleness threshold — so its alert should be closed.
        silent_start = self.now - datetime.timedelta(days=120)
        self._insert_reading_streak(silent_device, silent_start, 24, 100)

        active_start = self.now - datetime.timedelta(days=1)
        self._insert_reading_streak(active_device, active_start, 24, 0.1)

        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            silent_start - datetime.timedelta(days=1),
            self.now,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT alert_type, end_time FROM {self.test_meter_alerts_table}"
        )
        alert = self.cs.fetchone()
        self.assertEqual(alert[0], "high_daily_usage")
        self.assertIsNotNone(alert[1])  # IS_ACTIVE should be false — alert is closed

    def test_alert_stays_active_when_device_recent_relative_to_org(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        high_usage_device = "high_usage_device"
        other_device = "other_device"

        # high_usage_device had high usage 5 days ago with no reads since.
        # other_device has reads up to now, so org max is now.
        # The high_usage_device's last read is only 5 days older than org max — within
        # the staleness threshold — so the alert should remain active.
        streak_start = self.now - datetime.timedelta(days=5)
        self._insert_reading_streak(high_usage_device, streak_start, 24, 100)

        other_start = self.now - datetime.timedelta(days=1)
        self._insert_reading_streak(other_device, other_start, 24, 0.1)

        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            streak_start - datetime.timedelta(days=1),
            self.now,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT alert_type, end_time FROM {self.test_meter_alerts_table}"
        )
        alert = self.cs.fetchone()
        self.assertEqual(alert[0], "high_daily_usage")
        self.assertIsNone(alert[1])  # IS_ACTIVE should be true — alert stays open

    def test_alert_extended_on_high_daily_usage_over_multiple_days(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_id = "high_usage_device"

        # Two days of high usage to create a streak, no low usage after, status should be active
        start_streak_1 = self.now - datetime.timedelta(days=7)
        self._insert_reading_streak(device_id, start_streak_1, 24 * 2, 100)

        # Run function on first two days to create alert for that range
        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            start_streak_1 - datetime.timedelta(days=1),
            start_streak_1 + datetime.timedelta(days=2),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT alert_type, start_time, end_time FROM {self.test_meter_alerts_table}"
        )
        alert = self.cs.fetchone()
        self.assertIsNone(
            alert[2]
        )  # IS_ACTIVE should be true, so end_time should be NULL

        # Two days of high usage FOLLOWING the first streak (represents subsequent day's DAG run w/ new reads)
        start_streak_2 = start_streak_1 + datetime.timedelta(days=2)
        self._insert_reading_streak(device_id, start_streak_2, 24 * 2, 100)
        # Run function again on last days of streak, should get updated alert
        # that extends the end time instead of creating a new alert since it's the same streak
        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            start_streak_2 - datetime.timedelta(days=1),
            start_streak_2 + datetime.timedelta(days=2),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)

        self.cs.execute(
            f"SELECT alert_type, start_time, end_time FROM {self.test_meter_alerts_table}"
        )
        alert = self.cs.fetchone()
        self.assertEqual(alert[0], "high_daily_usage")
        self.assertEqual(
            alert[1], start_streak_1.replace(hour=0, minute=0, second=0, microsecond=0)
        )  # START_TIME should match the start of the streak
        self.assertIsNone(
            alert[2]
        )  # IS_ACTIVE should be true, so end_time should be NULL

    def test_alert_reprocessing_range_inside_existing_alert_is_same_alert(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_id = "high_usage_device"

        # Four days of high usage to create a streak, low usage after
        start_streak = self.now - datetime.timedelta(days=7)
        self._insert_reading_streak(device_id, start_streak, 24 * 4, 100)
        self._insert_reading_streak(
            device_id, start_streak + datetime.timedelta(days=4), 24 * 1, 0.01
        )

        # Run function on first two days to create alert for that range
        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            start_streak - datetime.timedelta(days=1),
            start_streak + datetime.timedelta(days=5),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT alert_type, start_time, end_time FROM {self.test_meter_alerts_table}"
        )
        original_alert = self.cs.fetchone()
        self.assertIsNotNone(original_alert[2])  # Closed by the low usage day

        # Run function again on middle of streak, should get same alert
        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            start_streak + datetime.timedelta(days=1),
            start_streak + datetime.timedelta(days=2),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT alert_type, start_time, end_time FROM {self.test_meter_alerts_table}"
        )
        # The narrow range doesn't see the day that closed the alert, but must not reopen or shorten it
        self.assertEqual(self.cs.fetchone(), original_alert)

    def test_gap_in_usage_creates_two_alerts(self):
        device_id = "gap_device"
        self._assert_num_rows(self.test_meter_alerts_table, 0)

        # 2 days over, 1 day under, 2 days over
        start_streak = pytz.UTC.localize(datetime.datetime(2024, 1, 1, 0, 0))
        self._insert_reading_streak(device_id, start_streak, 24 * 2, 100)
        self._insert_reading_streak(
            device_id, start_streak + datetime.timedelta(days=2), 24, 0.1
        )
        self._insert_reading_streak(
            device_id, start_streak + datetime.timedelta(days=3), 24 * 2, 100
        )

        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            start_streak,
            self.now,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        # Should be two distinct alerts because the gap broke the streak
        self._assert_num_rows(self.test_meter_alerts_table, 2)

    def test_one_alert_created_when_crossing_daylight_savings_time_boundary(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_id = "high_usage_device"
        # This date is right before the daylight savings time change in US (March 8, 2026), which causes a "missing hour" in the day.
        # We want to ensure that our logic still counts this as a continuous streak and does not create two separate alerts because of the DST gap.
        start_streak = datetime.datetime(2026, 3, 7)
        self._insert_reading_streak(device_id, start_streak, 24 * 2, 100)

        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            start_streak,
            start_streak + datetime.timedelta(days=3),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)

    def test_high_daily_usage_alert_detected_next_day_from_late_day_usage_is_active_then_closes(
        self,
    ):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_id = "late_usage_device"

        day = datetime.datetime(2026, 12, 6, tzinfo=pytz.UTC)
        # Usage on `day` is low until the evening, so the threshold is only crossed late in the day.
        self._insert_reading_streak(device_id, day, 18, 0.1)
        self._insert_reading_streak(
            device_id,
            day + datetime.timedelta(hours=18),
            6,
            5,
            insert_leading_zero=False,
        )
        # The next day's run sees `day` as complete, but its own day is still partial.
        self._insert_reading_streak(
            device_id,
            day + datetime.timedelta(days=1),
            18,
            0.1,
            insert_leading_zero=False,
        )

        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            day - datetime.timedelta(days=1),
            day + datetime.timedelta(days=1, hours=17, minutes=30),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT end_time FROM {self.test_meter_alerts_table}")
        self.assertIsNone(self.cs.fetchone()[0])  # Must not be closed on arrival

        # Once the day after the streak is complete and under the threshold, the alert closes.
        self._insert_reading_streak(
            device_id,
            day + datetime.timedelta(days=1, hours=18),
            6 + 12,
            0.1,
            insert_leading_zero=False,
        )
        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            day - datetime.timedelta(days=1),
            day + datetime.timedelta(days=2, hours=12),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT end_time FROM {self.test_meter_alerts_table}")
        self.assertEqual(self.cs.fetchone()[0], day + datetime.timedelta(days=1))

    def test_alert_closes_on_later_low_day_after_day_with_no_reads(self):
        device_id = "gap_then_low_device"
        day = datetime.datetime(2026, 12, 1, tzinfo=pytz.UTC)
        self._insert_reading_streak(device_id, day, 24, 100)
        # No reads on the day after the streak, so it can't confirm the streak ended.
        run_end = day + datetime.timedelta(days=2, hours=12)
        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            day - datetime.timedelta(days=1),
            run_end,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self.cs.execute(f"SELECT end_time FROM {self.test_meter_alerts_table}")
        self.assertIsNone(self.cs.fetchone()[0])

        # A full low day with reads two days later does.
        self._insert_reading_streak(
            device_id, day + datetime.timedelta(days=2), 24, 0.1
        )
        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            day - datetime.timedelta(days=1),
            day + datetime.timedelta(days=3, hours=12),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT end_time FROM {self.test_meter_alerts_table}")
        self.assertIsNotNone(self.cs.fetchone()[0])

    def test_streaks_separated_by_day_with_no_reads_leave_one_open_alert(self):
        device_id = "missing_day_device"
        day = datetime.datetime(2026, 12, 1, tzinfo=pytz.UTC)
        # High usage on days 1 and 3, no reads on day 2.
        self._insert_reading_streak(device_id, day, 24, 100)
        self._insert_reading_streak(
            device_id, day + datetime.timedelta(days=2), 24, 100
        )

        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            day - datetime.timedelta(days=1),
            day + datetime.timedelta(days=3, hours=12),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        # The first streak is closed by the later day with reads, only the latest is open.
        self._assert_num_rows(self.test_meter_alerts_table, 2)
        self.cs.execute(
            f"SELECT count(*) FROM {self.test_meter_alerts_table} WHERE end_time IS NULL"
        )
        self.assertEqual(self.cs.fetchone()[0], 1)

    def test_usage_split_across_utc_days_but_under_threshold_in_local_day_does_not_alert(
        self,
    ):
        self._use_org_timezone("America/Los_Angeles")
        device_id = "pacific_under_threshold_device"
        # Threshold is 10 CF. The UTC day Dec 16 totals 12 CF, but 6 CF falls on the Pacific evening
        # of Dec 15 and 6 CF on Pacific Dec 16.
        self._insert_reads_at(
            device_id,
            [
                (datetime.datetime(2026, 12, 16, 6, 0, tzinfo=pytz.UTC), 6),
                (datetime.datetime(2026, 12, 16, 20, 0, tzinfo=pytz.UTC), 6),
                (datetime.datetime(2026, 12, 17, 12, 0, tzinfo=pytz.UTC), 0.1),
            ],
        )

        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            datetime.datetime(2026, 12, 15, tzinfo=pytz.UTC),
            datetime.datetime(2026, 12, 17, 17, 0, tzinfo=pytz.UTC),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 0)

    def test_usage_over_threshold_in_local_day_alerts_when_split_across_utc_days(
        self,
    ):
        self._use_org_timezone("America/Los_Angeles")
        device_id = "pacific_over_threshold_device"
        # 6 CF at 3pm and 6 CF at 5pm Pacific on Dec 16 land on different UTC days, each under the 10 CF threshold.
        self._insert_reads_at(
            device_id,
            [
                (datetime.datetime(2026, 12, 16, 23, 0, tzinfo=pytz.UTC), 6),
                (datetime.datetime(2026, 12, 17, 1, 0, tzinfo=pytz.UTC), 6),
                (datetime.datetime(2026, 12, 17, 12, 0, tzinfo=pytz.UTC), 0.1),
            ],
        )

        self.snowflake_sink._upsert_daily_usage_threshold_alerts(
            self.conn,
            datetime.datetime(2026, 12, 15, tzinfo=pytz.UTC),
            datetime.datetime(2026, 12, 17, 17, 0, tzinfo=pytz.UTC),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT start_time FROM {self.test_meter_alerts_table}")
        self.assertEqual(
            self.cs.fetchone()[0], datetime.datetime(2026, 12, 16, tzinfo=pytz.UTC)
        )


class TestSnowflakeHighDailyUsageForContactPersonAlerts(
    BaseSnowflakeIntegrationTestCase
):

    def setUp(self):
        self.row_active_from = datetime.datetime.now(tz=pytz.UTC)
        self.now = datetime.datetime(2024, 1, 10, 12, 0, tzinfo=pytz.UTC)
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_meters_table} LIKE meters;"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_readings_table} LIKE readings;"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_meter_alerts_table} LIKE meter_alerts;"
        )

    def _set_thresholds(self, thresholds):
        # Reset the shared meter alert config to only carry the per-device account
        # thresholds this test cares about.
        self.snowflake_sink.meter_alerts = MeterAlertConfiguration(
            daily_high_usage_threshold=None,
            daily_high_usage_unit=None,
            account_level_daily_high_usage_thresholds=thresholds,
        )

    def test_alert_triggers_for_device_over_its_account_threshold(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_id = "account_threshold_device"
        # Each hourly read is 100 CF, so two full days is 2400 CF/day, well over the 500 CF threshold.
        start_streak = self.now - datetime.timedelta(days=7)
        self._insert_reading_streak(device_id, start_streak, 24 * 2, 100)

        self._set_thresholds(
            {device_id: AccountHighUsageThreshold(threshold=500, unit="CF")}
        )

        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            start_streak - datetime.timedelta(days=1),
            self.now,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT alert_type, start_time, source FROM {self.test_meter_alerts_table}"
        )
        alert = self.cs.fetchone()
        self.assertEqual(alert[0], "high_daily_usage_for_contact_person")
        self.assertEqual(
            alert[1], start_streak.replace(hour=0, minute=0, second=0, microsecond=0)
        )
        self.assertEqual(alert[2], "Current")

    def test_no_alert_for_device_without_configured_threshold(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_with_threshold = "has_threshold"
        device_without_threshold = "no_threshold"

        start_streak = self.now - datetime.timedelta(days=7)
        # Both devices have identical high usage
        self._insert_reading_streak(device_with_threshold, start_streak, 24 * 2, 100)
        self._insert_reading_streak(device_without_threshold, start_streak, 24 * 2, 100)

        # Only one device has an account threshold configured
        self._set_thresholds(
            {device_with_threshold: AccountHighUsageThreshold(threshold=500, unit="CF")}
        )

        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            start_streak - datetime.timedelta(days=1),
            self.now,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        # Only the device with a configured threshold should produce an alert
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT device_id FROM {self.test_meter_alerts_table}")
        self.assertEqual(self.cs.fetchone()[0], device_with_threshold)

    def test_each_device_compared_against_its_own_threshold(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        over_device = "over_device"
        under_device = "under_device"

        start_streak = self.now - datetime.timedelta(days=7)
        # Both devices use 2400 CF/day (24 * 100)
        self._insert_reading_streak(over_device, start_streak, 24 * 2, 100)
        self._insert_reading_streak(under_device, start_streak, 24 * 2, 100)

        # over_device's threshold is exceeded; under_device's threshold is far above its usage
        self._set_thresholds(
            {
                over_device: AccountHighUsageThreshold(threshold=500, unit="CF"),
                under_device: AccountHighUsageThreshold(threshold=100000, unit="CF"),
            }
        )

        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            start_streak - datetime.timedelta(days=1),
            self.now,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT device_id FROM {self.test_meter_alerts_table}")
        self.assertEqual(self.cs.fetchone()[0], over_device)

    def test_threshold_unit_is_converted_to_cf(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_id = "ccf_threshold_device"

        start_streak = self.now - datetime.timedelta(days=7)
        # 2400 CF/day of usage. A 30 CCF threshold is 3000 CF, so usage is UNDER the threshold
        # and no alert should fire. This proves the unit is converted before comparison.
        self._insert_reading_streak(device_id, start_streak, 24 * 2, 100)

        self._set_thresholds(
            {device_id: AccountHighUsageThreshold(threshold=30, unit="CCF")}
        )

        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            start_streak - datetime.timedelta(days=1),
            self.now,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 0)

    def test_no_alerts_created_when_no_thresholds_configured(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_id = "high_usage_device"
        start_streak = self.now - datetime.timedelta(days=7)
        self._insert_reading_streak(device_id, start_streak, 24 * 2, 100)

        self._set_thresholds({})

        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            start_streak - datetime.timedelta(days=1),
            self.now,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 0)

    def test_account_level_alert_detected_next_day_from_late_day_usage_is_active_then_closes(
        self,
    ):
        self._assert_num_rows(self.test_meter_alerts_table, 0)
        device_id = "late_usage_device"
        self._set_thresholds(
            {device_id: AccountHighUsageThreshold(threshold=10, unit="CF")}
        )

        day = datetime.datetime(2026, 12, 6, tzinfo=pytz.UTC)
        # Usage on `day` is low until the evening, so the threshold is only crossed late in the day.
        self._insert_reading_streak(device_id, day, 18, 0.1)
        self._insert_reading_streak(
            device_id,
            day + datetime.timedelta(hours=18),
            6,
            5,
            insert_leading_zero=False,
        )
        # The next day's run sees `day` as complete, but its own day is still partial.
        self._insert_reading_streak(
            device_id,
            day + datetime.timedelta(days=1),
            18,
            0.1,
            insert_leading_zero=False,
        )

        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            day - datetime.timedelta(days=1),
            day + datetime.timedelta(days=1, hours=17, minutes=30),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT end_time FROM {self.test_meter_alerts_table}")
        self.assertIsNone(self.cs.fetchone()[0])  # Must not be closed on arrival

        # Once the day after the streak is complete and under the threshold, the alert closes.
        self._insert_reading_streak(
            device_id,
            day + datetime.timedelta(days=1, hours=18),
            6 + 12,
            0.1,
            insert_leading_zero=False,
        )
        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            day - datetime.timedelta(days=1),
            day + datetime.timedelta(days=2, hours=12),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT end_time FROM {self.test_meter_alerts_table}")
        self.assertEqual(self.cs.fetchone()[0], day + datetime.timedelta(days=1))

    def test_account_level_alert_closes_on_later_low_day_after_day_with_no_reads(self):
        device_id = "account_gap_then_low_device"
        self._set_thresholds(
            {device_id: AccountHighUsageThreshold(threshold=10, unit="CF")}
        )
        day = datetime.datetime(2026, 12, 1, tzinfo=pytz.UTC)
        self._insert_reading_streak(device_id, day, 24, 100)

        # No reads on the day after the streak, so it can't confirm the streak ended.
        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            day - datetime.timedelta(days=1),
            day + datetime.timedelta(days=2, hours=12),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT end_time FROM {self.test_meter_alerts_table}")
        self.assertIsNone(self.cs.fetchone()[0])

        # A full low day with reads two days later does.
        self._insert_reading_streak(
            device_id, day + datetime.timedelta(days=2), 24, 0.1
        )
        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            day - datetime.timedelta(days=1),
            day + datetime.timedelta(days=3, hours=12),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT end_time FROM {self.test_meter_alerts_table}")
        self.assertIsNotNone(self.cs.fetchone()[0])

    def test_account_level_streaks_separated_by_day_with_no_reads_leave_one_open_alert(
        self,
    ):
        device_id = "missing_day_device"
        self._set_thresholds(
            {device_id: AccountHighUsageThreshold(threshold=10, unit="CF")}
        )
        day = datetime.datetime(2026, 12, 1, tzinfo=pytz.UTC)
        # High usage on days 1 and 3, no reads on day 2.
        self._insert_reading_streak(device_id, day, 24, 100)
        self._insert_reading_streak(
            device_id, day + datetime.timedelta(days=2), 24, 100
        )

        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            day - datetime.timedelta(days=1),
            day + datetime.timedelta(days=3, hours=12),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        # The first streak is closed by the later day with reads, only the latest is open.
        self._assert_num_rows(self.test_meter_alerts_table, 2)
        self.cs.execute(
            f"SELECT count(*) FROM {self.test_meter_alerts_table} WHERE end_time IS NULL"
        )
        self.assertEqual(self.cs.fetchone()[0], 1)

    def test_account_level_alert_reprocessing_range_inside_closed_alert_keeps_it_closed(
        self,
    ):
        device_id = "account_reprocess_device"
        self._set_thresholds(
            {device_id: AccountHighUsageThreshold(threshold=10, unit="CF")}
        )
        start_streak = datetime.datetime(2026, 12, 1, tzinfo=pytz.UTC)
        self._insert_reading_streak(device_id, start_streak, 24 * 4, 100)
        self._insert_reading_streak(
            device_id, start_streak + datetime.timedelta(days=4), 24, 0.01
        )
        kwargs = dict(
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            start_streak - datetime.timedelta(days=1),
            start_streak + datetime.timedelta(days=5),
            **kwargs,
        )
        self.cs.execute(
            f"SELECT start_time, end_time FROM {self.test_meter_alerts_table}"
        )
        original_alert = self.cs.fetchone()
        self.assertIsNotNone(original_alert[1])

        # Narrow range inside the streak doesn't see the day that closed it
        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            start_streak + datetime.timedelta(days=1),
            start_streak + datetime.timedelta(days=2),
            **kwargs,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT start_time, end_time FROM {self.test_meter_alerts_table}"
        )
        self.assertEqual(self.cs.fetchone(), original_alert)

    def test_account_threshold_usage_split_across_utc_days_but_under_threshold_in_local_day_does_not_alert(
        self,
    ):
        self._use_org_timezone("America/Los_Angeles")
        device_id = "pacific_under_threshold_device"
        self._set_thresholds(
            {device_id: AccountHighUsageThreshold(threshold=10, unit="CF")}
        )
        # Account threshold is 10 CF. The UTC day Dec 16 totals 12 CF, but 6 CF falls on the Pacific evening
        # of Dec 15 and 6 CF on Pacific Dec 16.
        self._insert_reads_at(
            device_id,
            [
                (datetime.datetime(2026, 12, 16, 6, 0, tzinfo=pytz.UTC), 6),
                (datetime.datetime(2026, 12, 16, 20, 0, tzinfo=pytz.UTC), 6),
                (datetime.datetime(2026, 12, 17, 12, 0, tzinfo=pytz.UTC), 0.1),
            ],
        )

        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            datetime.datetime(2026, 12, 15, tzinfo=pytz.UTC),
            datetime.datetime(2026, 12, 17, 17, 0, tzinfo=pytz.UTC),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 0)

    def test_account_threshold_usage_over_threshold_in_local_day_alerts_when_split_across_utc_days(
        self,
    ):
        self._use_org_timezone("America/Los_Angeles")
        device_id = "pacific_over_threshold_device"
        self._set_thresholds(
            {device_id: AccountHighUsageThreshold(threshold=10, unit="CF")}
        )
        # 6 CF at 3pm and 6 CF at 5pm Pacific on Dec 16 land on different UTC days, each under the 10 CF threshold.
        self._insert_reads_at(
            device_id,
            [
                (datetime.datetime(2026, 12, 16, 23, 0, tzinfo=pytz.UTC), 6),
                (datetime.datetime(2026, 12, 17, 1, 0, tzinfo=pytz.UTC), 6),
                (datetime.datetime(2026, 12, 17, 12, 0, tzinfo=pytz.UTC), 0.1),
            ],
        )

        self.snowflake_sink._upsert_account_level_daily_usage_threshold_alerts(
            self.conn,
            datetime.datetime(2026, 12, 15, tzinfo=pytz.UTC),
            datetime.datetime(2026, 12, 17, 17, 0, tzinfo=pytz.UTC),
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT start_time FROM {self.test_meter_alerts_table}")
        self.assertEqual(
            self.cs.fetchone()[0], datetime.datetime(2026, 12, 16, tzinfo=pytz.UTC)
        )


class TestSnowflakeContinuousFlowAlerts(BaseSnowflakeIntegrationTestCase):

    def setUp(self):
        self.row_active_from = datetime.datetime.now(tz=pytz.UTC)
        self.now = datetime.datetime(2024, 1, 10, 12, 0, tzinfo=pytz.UTC)
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_meters_table} LIKE meters;"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_readings_table} LIKE readings;"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_meter_alerts_table} LIKE meter_alerts;"
        )

    def test_alert_created_after_24_hour_streak(self):
        device_id = "leak_device"
        min_date = self.now - datetime.timedelta(hours=30)
        max_date = self.now + datetime.timedelta(days=3)
        self._assert_num_rows(self.test_meter_alerts_table, 0)

        # 1. Insert 25 hours of continuous flow (value > 0)
        start_streak = self.now - datetime.timedelta(hours=25)
        self._insert_reading_streak(device_id, start_streak, 25, 1.5)

        # 2. Run the function
        self.snowflake_sink._upsert_continuous_flow_alerts(
            self.conn,
            min_date,
            max_date,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        # 3. Assertions
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT alert_type, start_time, end_time, source FROM {self.test_meter_alerts_table}"
        )
        alert = self.cs.fetchone()
        self.assertEqual(alert[0], "continuous_flow")
        self.assertEqual(
            alert[1].isoformat(), start_streak.isoformat()
        )  # START_TIME should match the start of the streak
        self.assertIsNone(
            alert[2]
        )  # IS_ACTIVE should be true, so end_time should be NULL
        self.assertEqual(alert[3], "Current")

    def test_no_alert_when_streak_is_too_short(self):
        device_id = "short_streak_device"
        min_date = self.now - datetime.timedelta(hours=30)
        max_date = self.now + datetime.timedelta(days=3)

        # Insert only 10 hours of flow
        self._insert_reading_streak(
            device_id, self.now - datetime.timedelta(hours=10), 10, 5.0
        )

        self.snowflake_sink._upsert_continuous_flow_alerts(
            self.conn,
            min_date,
            max_date,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        # Should NOT result in an alert because threshold is 24 hours
        self._assert_num_rows(self.test_meter_alerts_table, 0)

    def test_alert_closed_when_flow_stops(self):
        device_id = "closed_leak_device"

        # 1. Create an active leak (25 hours of flow)
        min_date = self.now - datetime.timedelta(hours=30)
        max_date = self.now + datetime.timedelta(days=3)
        self._insert_reading_streak(device_id, min_date, 25, 1.0)
        self.snowflake_sink._upsert_continuous_flow_alerts(
            self.conn,
            min_date,
            max_date,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        # Validate that an alert was created and is active (end_time is NULL)
        self.cs.execute(
            f"SELECT end_time FROM {self.test_meter_alerts_table} WHERE device_id = '{device_id}'"
        )
        end_time = self.cs.fetchone()[0]
        self.assertIsNone(end_time)

        # 2. Insert a "zero" reading to break the leak
        zero_read = self._create_read(
            device_id=device_id,
            flowtime=self.now + datetime.timedelta(hours=1),
            interval_value=0.0,
        )
        self.snowflake_sink._upsert_reads(
            [zero_read], self.conn, table_name=self.test_readings_table
        )

        # 3. Run alerts again
        self.snowflake_sink._upsert_continuous_flow_alerts(
            self.conn,
            min_date,
            max_date,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        # 4. Verify the alert now has an END_TIME
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(
            f"SELECT end_time FROM {self.test_meter_alerts_table} WHERE device_id = '{device_id}'"
        )
        end_time = self.cs.fetchone()[0]
        self.assertIsNotNone(end_time)

    def test_alert_stays_active_even_if_register_read_occurs_after_streak(self):
        """
        Subeca had an issue where if there was a register read (which has interval_value=null) after a continuous flow streak,
        it would incorrectly close the alert because the logic was only looking at flowtime and not interval_value.
        This test ensures that the alert remains active in this scenario.
        """
        device_id = "leak_device"
        min_date = self.now - datetime.timedelta(hours=30)
        max_date = self.now + datetime.timedelta(days=3)
        self._assert_num_rows(self.test_meter_alerts_table, 0)

        # Insert 25 hours of continuous flow (value > 0)
        start_streak = self.now - datetime.timedelta(hours=25)
        self._insert_reading_streak(device_id, start_streak, 25, 1.5)

        # Insert a register read with interval_value=null after the streak
        register_read = self._create_read(
            device_id=device_id,
            flowtime=self.now + datetime.timedelta(hours=1),
            interval_value=None,
            register_value=12312.0,
        )
        self.snowflake_sink._upsert_reads(
            [register_read], self.conn, table_name=self.test_readings_table
        )

        # Run the function
        self.snowflake_sink._upsert_continuous_flow_alerts(
            self.conn,
            min_date,
            max_date,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        # 3. Assertions
        self._assert_num_rows(self.test_meter_alerts_table, 1)
        self.cs.execute(f"SELECT end_time FROM {self.test_meter_alerts_table}")
        alert = self.cs.fetchone()
        self.assertIsNone(
            alert[0]
        )  # IS_ACTIVE should be true, so end_time should be NULL

    def test_no_duplicate_row_error_when_two_streaks_match_same_existing_alert(self):
        """
        Two staging rows for the same device can both match the same existing active alert,
        causing a Snowflake "Duplicate row detected" MERGE error. This test exercises that
        case by creating two separate flow streaks with a gap between them, where an existing
        active alert already covers the time window.
        """
        device_id = "two_streak_device"
        min_date = self.now - datetime.timedelta(days=5)
        max_date = self.now + datetime.timedelta(days=1)

        # First run: insert one long streak to create an active alert
        streak1_start = self.now - datetime.timedelta(hours=100)
        self._insert_reading_streak(device_id, streak1_start, 72, 1.5)
        self.snowflake_sink._upsert_continuous_flow_alerts(
            self.conn,
            min_date,
            max_date,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)

        # Second run: insert two new streaks with a 6-hour gap between them.
        # Both streaks overlap with the existing active alert
        streak2_start = self.now - datetime.timedelta(hours=48)
        self._insert_reading_streak(
            device_id, streak2_start, 25, 1.5, insert_leading_zero=False
        )

        gap_hours = 6
        streak3_start = streak2_start + datetime.timedelta(hours=25 + gap_hours)
        self._insert_reading_streak(
            device_id, streak3_start, 25, 1.5, insert_leading_zero=False
        )

        self.snowflake_sink._upsert_continuous_flow_alerts(
            self.conn,
            min_date,
            max_date,
            org_id="org1",
            meter_alerts_table_name=self.test_meter_alerts_table,
            readings_table_name=self.test_readings_table,
        )

        # Now two alerts: original is set as inactive and a new active alert is created
        self._assert_num_rows(self.test_meter_alerts_table, 2)


class TestSnowflakeExtractedAlerts(BaseSnowflakeIntegrationTestCase):

    def setUp(self):
        self.row_active_from = datetime.datetime.now(tz=pytz.UTC)
        self.now = datetime.datetime(2024, 1, 10, 12, 0, tzinfo=pytz.UTC)
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_meters_table} LIKE meters;"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_readings_table} LIKE readings;"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_meter_alerts_table} LIKE meter_alerts;"
        )

    def test_creates_new_alerts(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)

        start_time = self.now - datetime.timedelta(days=5)
        end_time = self.now - datetime.timedelta(days=2)

        alerts = [
            GeneralMeterAlert(
                org_id="org1",
                device_id="device1",
                alert_type="Leak - Now",
                start_time=start_time,
                end_time=end_time,
                source="Subeca",
            ),
            # Active alert of same type as above but different start time
            GeneralMeterAlert(
                org_id="org1",
                device_id="device1",
                alert_type="Leak - Now",
                start_time=self.now,
                end_time=None,
                source="Subeca",
            ),
            # Same as first alert but different type
            GeneralMeterAlert(
                org_id="org1",
                device_id="device1",
                alert_type="Tamper",
                start_time=start_time,
                end_time=end_time,
                source="Subeca",
            ),
            # Different device
            GeneralMeterAlert(
                org_id="org1",
                device_id="device2",
                alert_type="Leak - Now",
                start_time=start_time,
                end_time=end_time,
                source="Subeca",
            ),
            # Different org
            GeneralMeterAlert(
                org_id="org2",
                device_id="device1",
                alert_type="Leak - Now",
                start_time=start_time,
                end_time=end_time,
                source="Subeca",
            ),
        ]

        self.snowflake_sink._upsert_extracted_meter_alerts(
            alerts=alerts,
            conn=self.conn,
            meter_alerts_table_name=self.test_meter_alerts_table,
        )

        self._assert_num_rows(self.test_meter_alerts_table, 5)
        self.cs.execute(
            f"SELECT org_id, device_id, alert_type, start_time, end_time, source FROM {self.test_meter_alerts_table} ORDER BY org_id, device_id, alert_type, start_time"
        )
        alerts = self.cs.fetchall()

        self.assertEqual(
            alerts[0], ("org1", "device1", "Leak - Now", start_time, end_time, "Subeca")
        )
        self.assertEqual(
            alerts[1], ("org1", "device1", "Leak - Now", self.now, None, "Subeca")
        )  # Active alert, end_time should be NULL
        self.assertEqual(
            alerts[2], ("org1", "device1", "Tamper", start_time, end_time, "Subeca")
        )
        self.assertEqual(
            alerts[3], ("org1", "device2", "Leak - Now", start_time, end_time, "Subeca")
        )
        self.assertEqual(
            alerts[4], ("org2", "device1", "Leak - Now", start_time, end_time, "Subeca")
        )

    def test_sets_existing_alert_to_inactive(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)

        start_time = self.now - datetime.timedelta(days=5)
        end_time = self.now - datetime.timedelta(days=2)

        active_alert = GeneralMeterAlert(
            org_id="org1",
            device_id="device1",
            alert_type="Leak - Now",
            start_time=start_time,
            end_time=None,
            source="Subeca",
        )
        self.snowflake_sink._upsert_extracted_meter_alerts(
            alerts=[active_alert],
            conn=self.conn,
            meter_alerts_table_name=self.test_meter_alerts_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)

        alert_but_now_inactive = GeneralMeterAlert(
            org_id="org1",
            device_id="device1",
            alert_type="Leak - Now",
            start_time=start_time,
            end_time=end_time,
            source="Subeca",
        )
        self.snowflake_sink._upsert_extracted_meter_alerts(
            alerts=[alert_but_now_inactive],
            conn=self.conn,
            meter_alerts_table_name=self.test_meter_alerts_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)

        self.cs.execute(
            f"SELECT org_id, device_id, alert_type, start_time, end_time FROM {self.test_meter_alerts_table} ORDER BY org_id, device_id, alert_type, start_time"
        )
        alerts = self.cs.fetchall()
        self.assertEqual(
            alerts[0], ("org1", "device1", "Leak - Now", start_time, end_time)
        )

    def test_preserves_existing_alert(self):
        self._assert_num_rows(self.test_meter_alerts_table, 0)

        start_time = self.now - datetime.timedelta(days=5)

        active_alert = GeneralMeterAlert(
            org_id="org1",
            device_id="device1",
            alert_type="Leak - Now",
            start_time=start_time,
            end_time=None,
            source="Subeca",
        )
        self.snowflake_sink._upsert_extracted_meter_alerts(
            alerts=[active_alert],
            conn=self.conn,
            meter_alerts_table_name=self.test_meter_alerts_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)

        # Upsert it again, should have the same row as before
        self.snowflake_sink._upsert_extracted_meter_alerts(
            alerts=[active_alert],
            conn=self.conn,
            meter_alerts_table_name=self.test_meter_alerts_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)

    def test_no_duplicate_row_error_when_two_alerts_match_same_existing_active_alert(
        self,
    ):
        """
        Two staging rows for the same device/alert_type can both match the same existing
        active alert, causing a Snowflake "Duplicate row detected" MERGE error. Only the
        oldest staging row should be allowed to match the existing active alert; newer rows
        should be inserted as new alerts.
        """
        # First run: create an active alert
        existing_active_alert = GeneralMeterAlert(
            org_id="org1",
            device_id="device1",
            alert_type="Leak - Now",
            start_time=self.now - datetime.timedelta(days=5),
            end_time=None,
            source="Subeca",
        )
        self.snowflake_sink._upsert_extracted_meter_alerts(
            alerts=[existing_active_alert],
            conn=self.conn,
            meter_alerts_table_name=self.test_meter_alerts_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)

        # Second run: two new alerts for the same device/type. The older one closed,
        # the newer one is active. Both would match the existing active alert without the fix.
        older_alert = GeneralMeterAlert(
            org_id="org1",
            device_id="device1",
            alert_type="Leak - Now",
            start_time=self.now - datetime.timedelta(days=2),
            end_time=self.now - datetime.timedelta(days=1),
            source="Subeca",
        )
        newer_active_alert = GeneralMeterAlert(
            org_id="org1",
            device_id="device1",
            alert_type="Leak - Now",
            start_time=self.now - datetime.timedelta(hours=6),
            end_time=None,
            source="Subeca",
        )

        # Should not raise "Duplicate row detected"
        self.snowflake_sink._upsert_extracted_meter_alerts(
            alerts=[older_alert, newer_active_alert],
            conn=self.conn,
            meter_alerts_table_name=self.test_meter_alerts_table,
        )

        # The existing active alert is updated by the oldest staging row (older_alert).
        # The newer active alert is inserted as a new row.
        self._assert_num_rows(self.test_meter_alerts_table, 2)

    def test_no_duplicate_row_error_when_two_closed_staging_rows_match_one_wide_existing_closed_alert(
        self,
    ):
        """
        Two inactive staging rows for the same device/alert_type can both overlap a single wider
        existing inactive alert, e.g. during a backfill for days in the middle of the existing alert period. Only the
        oldest staging row should match the existing alert (trimming its end_time); the non-oldest
        row should be inserted as a new separate alert.
        """
        t = self.now
        # First run: create a wide closed alert (T-10 → T+10)
        existing_closed_alert = GeneralMeterAlert(
            org_id="org1",
            device_id="device_closed",
            alert_type="Leak - Now",
            start_time=t - datetime.timedelta(days=10),
            end_time=t + datetime.timedelta(days=10),
            source="beacon",
        )
        self.snowflake_sink._upsert_extracted_meter_alerts(
            alerts=[existing_closed_alert],
            conn=self.conn,
            meter_alerts_table_name=self.test_meter_alerts_table,
        )
        self._assert_num_rows(self.test_meter_alerts_table, 1)

        # Second run: two closed staging rows, both overlapping the existing wide alert.
        # The oldest ends at T-5; the non-oldest starts at T-3.
        oldest_oldest_staging_before_any_existing_alerts = GeneralMeterAlert(
            org_id="org1",
            device_id="device_closed",
            alert_type="Leak - Now",
            start_time=t - datetime.timedelta(days=100),
            end_time=t - datetime.timedelta(days=99),
            source="beacon",
        )
        oldest_matching_staging = GeneralMeterAlert(
            org_id="org1",
            device_id="device_closed",
            alert_type="Leak - Now",
            start_time=t - datetime.timedelta(days=8),
            end_time=t - datetime.timedelta(days=5),
            source="beacon",
        )
        non_oldest_staging = GeneralMeterAlert(
            org_id="org1",
            device_id="device_closed",
            alert_type="Leak - Now",
            start_time=t - datetime.timedelta(days=3),
            end_time=t - datetime.timedelta(days=1),
            source="beacon",
        )

        # Should not raise "Duplicate row detected"
        self.snowflake_sink._upsert_extracted_meter_alerts(
            alerts=[
                oldest_oldest_staging_before_any_existing_alerts,
                oldest_matching_staging,
                non_oldest_staging,
            ],
            conn=self.conn,
            meter_alerts_table_name=self.test_meter_alerts_table,
        )

        # Existing alert trimmed to oldest staging row's end; non-oldest inserted as new alert
        self._assert_num_rows(self.test_meter_alerts_table, 3)

        self.cs.execute(
            f"SELECT start_time, end_time FROM {self.test_meter_alerts_table} ORDER BY start_time ASC"
        )
        rows = self.cs.fetchall()
        # First alert: original start, trimmed to oldest staging row's end
        self.assertEqual(rows[1][0], t - datetime.timedelta(days=10))
        self.assertEqual(rows[1][1], t - datetime.timedelta(days=5))
        # Second alert: non-oldest staging row inserted as new
        self.assertEqual(rows[2][0], t - datetime.timedelta(days=3))
        self.assertEqual(rows[2][1], t - datetime.timedelta(days=1))

    def test_catches_duplicate_alerts(self):
        alert = GeneralMeterAlert(
            org_id="org1",
            device_id="device1",
            alert_type="Leak - Now",
            start_time=self.now - datetime.timedelta(days=5),
            end_time=None,
            source="Subeca",
        )
        with self.assertRaises(ValueError):
            self.snowflake_sink._verify_no_duplicate_alerts(
                # Duplicate alerts
                alerts=[alert, alert],
            )


class TestSnowflakeDataQualityChecks(BaseSnowflakeIntegrationTestCase):

    def setUp(self):
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_meters_table} LIKE meters;"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_readings_table} LIKE readings;"
        )

    def test_meter_uniqueness__passes_when_meters_unique(self):
        check = SnowflakeMetersUniqueByDeviceIdCheck(
            connection=self.conn,
            meter_table_name=self.test_meters_table,
        )
        meter1 = self._create_meter(device_id="1")
        meter2 = self._create_meter(device_id="2")
        self.snowflake_sink._upsert_meters(
            [meter1, meter2],
            self.conn,
            row_active_from=datetime.datetime.now(),
            table_name=self.test_meters_table,
        )
        self.assertTrue(check.check())

    def test_meter_uniqueness__passes_when_meters_unique(self):
        check = SnowflakeReadingsUniqueByDeviceIdAndFlowtimeCheck(
            connection=self.conn,
            readings_table_name=self.test_readings_table,
        )
        reading1 = self._create_read(device_id="1")
        reading2 = self._create_read(device_id="2")
        self.snowflake_sink._upsert_reads(
            [reading1, reading2],
            self.conn,
            table_name=self.test_readings_table,
        )
        self.assertTrue(check.check())


class IntTestSubecaRawAccountsLoader(RawAccountsLoader):
    # Override the table name for the integration test
    def table_name(self) -> str:
        return "SUBECA_ACCOUNT_BASE_int_test"


class IntTestSubecaRawLatestReadingLoader(RawLatestReadingLoader):
    # Override the table name for the integration test
    def table_name(self) -> str:
        return "SUBECA_DEVICE_LATEST_READ_BASE_int_test"


class IntTestSubecaRawUsageLoader(RawUsageLoader):
    # Override the table name for the integration test
    def table_name(self) -> str:
        return "SUBECA_USAGE_BASE_int_test"


class TestSubecaRawSnowflakeLoader(BaseSnowflakeIntegrationTestCase):

    def setUp(self):
        self.test_subeca_account_base_table = "SUBECA_ACCOUNT_BASE_int_test"
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_subeca_account_base_table} LIKE SUBECA_ACCOUNT_BASE;"
        )
        self.test_subeca_device_latest_read_base_table = (
            "SUBECA_DEVICE_LATEST_READ_BASE_int_test"
        )
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_subeca_device_latest_read_base_table} LIKE SUBECA_DEVICE_LATEST_READ_BASE;"
        )
        self.test_subeca_usage_base_table = "SUBECA_USAGE_BASE_int_test"
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_subeca_usage_base_table} LIKE SUBECA_USAGE_BASE;"
        )
        self.loader = RawSnowflakeLoader.with_table_loaders(
            [
                IntTestSubecaRawAccountsLoader(),
                IntTestSubecaRawLatestReadingLoader(),
                IntTestSubecaRawUsageLoader(),
            ]
        )

    def test_load_upserts_new_row(self):
        latest_reading = SubecaReading(
            deviceId="testDeviceId",
            usageTime="2025-01-01",
            value="1",
            unit="CF",
        )
        accounts = [
            SubecaAccount(
                accountId="accountId",
                accountStatus="accountStatus",
                meterSerial="meterSerial",
                billingRoute="billingRoute",
                registerSerial="registerSerial",
                meterSize="meterSize",
                createdAt="createdAt",
                deviceId="testDeviceId",
                activeProtocol="activeProtocol",
                installationDate="installationDate",
                latestCommunicationDate="latestCommunicationDate",
                latestReading=latest_reading,
            )
        ]
        usages = [
            SubecaReading(
                deviceId="testDeviceId",
                usageTime="2025-02-01",
                value="44",
                unit="CF",
            )
        ]
        extract_outputs = ExtractOutput(
            {
                "accounts.json": "\n".join(
                    json.dumps(i, cls=DataclassJSONEncoder) for i in accounts
                ),
                "usages.json": "\n".join(
                    json.dumps(i, cls=DataclassJSONEncoder) for i in usages
                ),
            }
        )

        self._assert_num_rows(self.test_subeca_account_base_table, 0)
        self._assert_num_rows(self.test_subeca_usage_base_table, 0)
        self._assert_num_rows(self.test_subeca_device_latest_read_base_table, 0)

        # Load data into empty table
        self.loader.load(
            "run-1",
            "org1",
            pytz.UTC,
            extract_outputs,
            self.conn,
        )
        self._assert_num_rows(self.test_subeca_account_base_table, 1)
        self._assert_num_rows(self.test_subeca_usage_base_table, 1)
        self._assert_num_rows(self.test_subeca_device_latest_read_base_table, 1)

        # Load data again and make sure it didn't create new rows
        self.loader.load(
            "run-1",
            "org1",
            pytz.UTC,
            extract_outputs,
            self.conn,
        )
        self._assert_num_rows(self.test_subeca_account_base_table, 1)
        self._assert_num_rows(self.test_subeca_usage_base_table, 1)
        self._assert_num_rows(self.test_subeca_device_latest_read_base_table, 1)

        # Check account table has correct values
        self.cs.execute(f"SELECT * FROM {self.test_subeca_account_base_table}")
        account = self.cs.fetchone()
        self.assertEqual("org1", account[0])
        self.assertEqual("testDeviceId", account[9])

        # Check usage table has correct values
        self.cs.execute(f"SELECT * FROM {self.test_subeca_usage_base_table}")
        usage = self.cs.fetchone()
        self.assertEqual("testDeviceId", usage[2])
        self.assertEqual("2025-02-01", usage[3])
        self.assertEqual("CF", usage[4])
        self.assertEqual("44", usage[5])

        # Check latest reading table has correct values
        self.cs.execute(
            f"SELECT * FROM {self.test_subeca_device_latest_read_base_table}"
        )
        latest_read = self.cs.fetchone()
        self.assertEqual("testDeviceId", latest_read[2])
        self.assertEqual("2025-01-01", latest_read[3])
        self.assertEqual("CF", latest_read[4])
        self.assertEqual("1", latest_read[5])


class IntTestAclaraBaseTableLoader(AclaraBaseTableLoader):
    # Override the table name for the integration test
    def table_name(self) -> str:
        return "ACLARA_BASE_int_test"


class TestAclaraRawSnowflakeLoader(BaseSnowflakeIntegrationTestCase):

    def setUp(self):
        table_loader = IntTestAclaraBaseTableLoader()
        self.test_aclara_base_table = table_loader.table_name()
        self.cs.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {self.test_aclara_base_table} LIKE ACLARA_BASE;"
        )
        self.loader = RawSnowflakeLoader.with_table_loaders([table_loader])

    def test_load_upserts_new_row(self):
        meter_and_read = AclaraMeterAndRead(
            AccountNumber="17305709",
            MeterSN="1",
            MTUID="2",
            Port="1",
            AccountType="Residential",
            Address1="12 MY LN",
            City="LOS ANGELES",
            State="CA",
            Zip="00000",
            RawRead="23497071",
            ScaledRead="1",
            ReadingTime="2025-05-25 16:00:00.000",
            LocalTime="2025-05-25 09:00:00.000",
            Active="1",
            Scalar="0.001",
            MeterTypeID="2212",
            Vendor="BADGER",
            Model="HR-E LCD",
            Description="Badger M25/LP HRE LCD 5/8x3/4in 9D 0.001CuFt",
            ReadInterval="60",
        )

        extract_outputs = ExtractOutput(
            {
                "meters_and_reads.json": "\n".join(
                    json.dumps(i, cls=DataclassJSONEncoder) for i in [meter_and_read]
                ),
            }
        )

        self._assert_num_rows(self.test_aclara_base_table, 0)

        # Load data into empty table
        self.loader.load(
            "run-1",
            "org1",
            pytz.UTC,
            extract_outputs,
            self.conn,
        )
        self._assert_num_rows(self.test_aclara_base_table, 1)

        # Load data again and make sure it didn't create new rows
        self.loader.load(
            "run-1",
            "org1",
            pytz.UTC,
            extract_outputs,
            self.conn,
        )
        self._assert_num_rows(self.test_aclara_base_table, 1)

        # Check account table has correct values
        self.cs.execute(f"SELECT * FROM {self.test_aclara_base_table}")
        meter_and_read = self.cs.fetchone()
        self.assertEqual("org1", meter_and_read[0])
        self.assertEqual("17305709", meter_and_read[3])


if __name__ == "__main__":
    unittest.main()
