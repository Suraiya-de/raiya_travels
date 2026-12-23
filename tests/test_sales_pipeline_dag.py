"""Checks that sales_pipeline keeps the DE-5 settings: one retry, one writer at a time,
the run date passed to dbt as `day`, and load_raw before dbt_build.

Run inside the Airflow image (see README, "Airflow: sales_pipeline"):
    docker compose run --rm -v ./tests:/opt/airflow/tests airflow-scheduler \
        python -m unittest discover -s /opt/airflow/tests -v
"""
import importlib.util
import unittest
from pathlib import Path

DAG_FILE = Path("/opt/airflow/dags/sales_pipeline.py")


def load_dag():
    spec = importlib.util.spec_from_file_location("sales_pipeline", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag


class SalesPipelineDagTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dag = load_dag()

    def test_runs_load_raw_then_dbt_build(self):
        self.assertEqual({"load_raw", "dbt_build"}, set(self.dag.task_ids))
        self.assertEqual({"dbt_build"}, self.dag.get_task("load_raw").downstream_task_ids)

    def test_every_task_retries_once(self):
        for task in self.dag.tasks:
            with self.subTest(task=task.task_id):
                self.assertEqual(1, task.retries)

    def test_one_run_and_one_warehouse_writer_at_a_time(self):
        self.assertEqual(1, self.dag.max_active_runs)
        for task in self.dag.tasks:
            with self.subTest(task=task.task_id):
                self.assertEqual("raiya_warehouse", task.pool)

    def test_dbt_build_gets_the_run_date_as_day(self):
        command = self.dag.get_task("dbt_build").bash_command
        self.assertIn("dbt build ", command)
        self.assertIn("{day: \"{{ ds }}\"}", command)

    def test_does_not_create_runs_for_past_dates_on_unpause(self):
        self.assertFalse(self.dag.catchup)


if __name__ == "__main__":
    unittest.main()
