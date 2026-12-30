from pathlib import Path
import unittest
import duckdb


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DB_PATH = PROJECT_ROOT / "warehouse" / "loans_dw.duckdb"


class TestLP002ModelIntegrity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not DB_PATH.is_file():
            raise FileNotFoundError(f"Database not found: {DB_PATH}")

        cls.con = duckdb.connect(str(DB_PATH), read_only=True)

    @classmethod
    def tearDownClass(cls):
        cls.con.close()

    def test_dimension_grain(self):
        result = self.con.execute("""
            SELECT
                COUNT(*), COUNT(DISTINCT loan_id)
            FROM modeled.dim_loan
        """).fetchone()

        self.assertEqual(result, (8, 8))



    def test_fact_grain(self):
        result = self.con.execute("""
            SELECT
                COUNT(*),
                COUNT(DISTINCT (loan_id, reporting_period_key))
            FROM modeled.fact_loan_performance
        """).fetchone()

        self.assertEqual(result, (757, 757))


    def test_no_join_fanout(self):
        result = self.con.execute("""
            SELECT COUNT(*), COUNT(d.loan_id)
            FROM modeled.fact_loan_performance f
            LEFT JOIN modeled.dim_loan d
                ON f.loan_id = d.loan_id
        """).fetchone()

        self.assertEqual(result, (757, 757))


    def test_historical_null_preserved(self):
        result = self.con.execute("""
            SELECT COUNT(*)
            FROM modeled.fact_loan_performance
            WHERE loan_id = 100829595540
                AND reporting_period_key = 102018
                AND servicer_name IS NULL
        """).fetchone()[0]

        self.assertEqual(result, 1)

if __name__ == "__main__":
    unittest.main()
