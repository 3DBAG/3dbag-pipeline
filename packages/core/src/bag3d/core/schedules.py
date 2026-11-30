from dagster import DefaultScheduleStatus, ScheduleDefinition

from bag3d.core.jobs import INTEGRATION_DATA_JOB_NAME

integration_data_schedule = ScheduleDefinition(
    name="integration_data_monthly",
    job_name=INTEGRATION_DATA_JOB_NAME,
    cron_schedule="0 2 1 * *",
    execution_timezone="Europe/Amsterdam",
    default_status=DefaultScheduleStatus.STOPPED,
)
