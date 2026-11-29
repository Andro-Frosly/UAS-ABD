import csv
import io
import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "jobs")))
import mapper
import reducer


def make_csv_row(category="Electronics", order_id="ORD-12345", **overrides):
    row = [f"val_{i}" for i in range(62)]
    row[0] = order_id
    row[23] = category
    for idx, val in overrides.items():
        row[int(idx)] = val
    buf = io.StringIO()
    csv.writer(buf).writerow(row)
    return buf.getvalue()


class TestMapReduce(unittest.TestCase):
    def test_mapper_header_and_normal_rows(self):
        header_row = make_csv_row(category="category", order_id="order_id")
        data1 = make_csv_row(category="Electronics", order_id="ORD-1")
        data2 = make_csv_row(category="Home", order_id="ORD-2")
        out, err = io.StringIO(), io.StringIO()
        mapper.process_stream(io.StringIO(header_row + data1 + data2), out, err)
        self.assertEqual(out.getvalue(), "Electronics\t1\nHome\t1\n")
        self.assertEqual(err.getvalue(), "")

    def test_mapper_split_without_header(self):
        data = make_csv_row(category="Sports") + make_csv_row(category="Health")
        out, err = io.StringIO(), io.StringIO()
        mapper.process_stream(io.StringIO(data), out, err)
        self.assertEqual(out.getvalue(), "Sports\t1\nHealth\t1\n")

    def test_mapper_empty_input(self):
        out, err = io.StringIO(), io.StringIO()
        mapper.process_stream(io.StringIO(""), out, err)
        self.assertEqual(out.getvalue(), "")
        self.assertEqual(err.getvalue(), "")

    def test_mapper_quoted_commas(self):
        row = make_csv_row(category="Electronics", **{"49": "Great, fast delivery!"})
        out, err = io.StringIO(), io.StringIO()
        mapper.process_stream(io.StringIO(row), out, err)
        self.assertEqual(out.getvalue(), "Electronics\t1\n")

    def test_mapper_malformed_and_blank_category(self):
        bad_row = "ORD-BAD,2024-01-01,2024\n"
        blank_cat = make_csv_row(category="   ")
        good_row = make_csv_row(category="Clothing")
        out, err = io.StringIO(), io.StringIO()
        mapper.process_stream(io.StringIO(bad_row + blank_cat + good_row), out, err)
        self.assertEqual(out.getvalue(), "Clothing\t1\n")
        self.assertIn("malformed=1", err.getvalue())
        self.assertIn("blank_category=1", err.getvalue())

    def test_reducer_empty_input_no_crash(self):
        out, err = io.StringIO(), io.StringIO()
        reducer.reduce_stream(io.StringIO(""), out, err)
        self.assertEqual(out.getvalue(), "")
        self.assertEqual(err.getvalue(), "")

    def test_reducer_malformed_lines(self):
        stdin = io.StringIO("badline\nElectronics\tnotanint\n\t1\nElectronics\t2\nElectronics\t3\n")
        out, err = io.StringIO(), io.StringIO()
        reducer.reduce_stream(stdin, out, err)
        self.assertEqual(out.getvalue(), "Electronics\t5\n")
        self.assertIn("skipped_malformed=3", err.getvalue())

    def test_end_to_end_multiple_categories(self):
        rows = (
            make_csv_row(category="category", order_id="order_id")
            + make_csv_row(category="Sports")
            + make_csv_row(category="Electronics")
            + make_csv_row(category="Sports")
            + make_csv_row(category="Clothing")
            + make_csv_row(category="Electronics")
            + make_csv_row(category="Electronics")
        )
        map_out, map_err = io.StringIO(), io.StringIO()
        mapper.process_stream(io.StringIO(rows), map_out, map_err)
        sorted_lines = "\n".join(sorted(map_out.getvalue().strip().splitlines())) + "\n"
        red_out, red_err = io.StringIO(), io.StringIO()
        reducer.reduce_stream(io.StringIO(sorted_lines), red_out, red_err)
        self.assertEqual(
            red_out.getvalue(),
            "Clothing\t1\nElectronics\t3\nSports\t2\n",
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
