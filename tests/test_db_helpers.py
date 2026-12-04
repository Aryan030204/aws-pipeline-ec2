import unittest
from unittest import mock
from unittest.mock import MagicMock

from pipeline import db


class ExecutemanyChunkedTests(unittest.TestCase):
    def test_empty_rows_is_noop(self):
        cur, conn = MagicMock(), MagicMock()
        self.assertEqual(db.executemany_chunked(cur, conn, "SQL", []), 0)
        cur.executemany.assert_not_called()
        conn.commit.assert_not_called()

    def test_chunks_and_commits_between(self):
        cur, conn = MagicMock(), MagicMock()
        rows = [(i,) for i in range(5)]
        self.assertEqual(db.executemany_chunked(cur, conn, "SQL", rows, chunk_size=2), 5)
        self.assertEqual([len(c.args[1]) for c in cur.executemany.call_args_list], [2, 2, 1])
        self.assertEqual(conn.commit.call_count, 3)

    def test_single_commit_when_not_committing_between(self):
        cur, conn = MagicMock(), MagicMock()
        db.executemany_chunked(cur, conn, "SQL", [(1,), (2,), (3,)], chunk_size=1, commit_between_chunks=False)
        self.assertEqual(cur.executemany.call_count, 3)
        self.assertEqual(conn.commit.call_count, 1)


class PoolReleaseTests(unittest.TestCase):
    def _pool(self):
        return db.BrandConnectionPool({}, max_size=2)

    def test_unread_result_is_drained_before_the_connection_is_pooled(self):
        pool, cnx = self._pool(), MagicMock(unread_result=True, in_transaction=False)
        pool.release(cnx)
        cnx.consume_results.assert_called_once()
        cnx.close.assert_not_called()
        self.assertIs(pool._free.get_nowait(), cnx)

    def test_a_connection_that_cannot_be_drained_is_closed_not_pooled(self):
        pool, cnx = self._pool(), MagicMock(unread_result=True)
        cnx.consume_results.side_effect = Exception("boom")
        pool.release(cnx)
        cnx.close.assert_called_once()
        self.assertTrue(pool._free.empty())

    def test_a_clean_connection_is_pooled_without_draining(self):
        pool, cnx = self._pool(), MagicMock(unread_result=False, in_transaction=False)
        pool.release(cnx)
        cnx.consume_results.assert_not_called()
        self.assertIs(pool._free.get_nowait(), cnx)


def _fake_cnx(select_rows=None, unread=False, more=False, execute_error=None):
    cnx = MagicMock(unread_result=unread, have_next_result=more)
    cur = cnx.cursor.return_value
    if execute_error is not None:
        cur.execute.side_effect = execute_error
    cur.fetchall.return_value = [(1,)] if select_rows is None else select_rows
    return cnx


class InStepHealthCheckTests(unittest.TestCase):
    def test_a_healthy_connection_passes(self):
        self.assertTrue(db._connection_is_in_step(_fake_cnx()))

    def test_an_out_of_step_connection_fails(self):
        # A stale reply answers the SELECT 1: wrong rows, or no result set at all.
        self.assertFalse(db._connection_is_in_step(_fake_cnx(select_rows=[(42,)])))
        self.assertFalse(db._connection_is_in_step(_fake_cnx(execute_error=Exception("No result set"))))

    def test_pending_results_fail_without_running_the_check(self):
        for cnx in (_fake_cnx(unread=True), _fake_cnx(more=True)):
            self.assertFalse(db._connection_is_in_step(cnx))
            cnx.cursor.assert_not_called()

    def test_the_pool_drops_an_out_of_step_connection_and_hands_out_the_next(self):
        pool = db.BrandConnectionPool({}, max_size=2)
        good, bad = _fake_cnx(), _fake_cnx(select_rows=[(42,)])
        pool._free.put_nowait(good)
        pool._free.put_nowait(bad)  # LIFO: tried first
        cnx, reused = pool.get_connection()
        self.assertIs(cnx, good)
        self.assertTrue(reused)
        bad.close.assert_called_once()


class FailedBlockDiscardTests(unittest.TestCase):
    def _run(self, raise_inside):
        pool = db.BrandConnectionPool({}, max_size=2)
        raw = _fake_cnx()
        raw.in_transaction = False
        handle = db._PooledConnectionHandle(raw, pool)
        with mock.patch.object(db, "brand_db_configs", {7: {"host": "h"}}), \
             mock.patch.object(db, "_open_mysql_connection_once", return_value=handle):
            if raise_inside:
                with self.assertRaises(RuntimeError):
                    with db.get_db_connection(7):
                        raise RuntimeError("Unread result found")
            else:
                with db.get_db_connection(7):
                    pass
        return pool, raw

    def test_a_connection_from_a_failed_block_is_closed_not_pooled(self):
        pool, raw = self._run(raise_inside=True)
        raw.close.assert_called_once()
        self.assertTrue(pool._free.empty())

    def test_a_connection_from_a_clean_block_goes_back_to_the_pool(self):
        pool, raw = self._run(raise_inside=False)
        raw.close.assert_not_called()
        self.assertIs(pool._free.get_nowait(), raw)


class MiscTests(unittest.TestCase):
    def test_ssl_error_detection(self):
        self.assertTrue(db._is_ssl_connection_error(Exception("SSL handshake failed")))
        self.assertTrue(db._is_ssl_connection_error(Exception("certificate verify failed")))
        self.assertFalse(db._is_ssl_connection_error(Exception("access denied")))

    def test_config_without_ssl_strips_keys_and_does_not_mutate(self):
        cfg = {"host": "h", "ssl_ca": "x", "ssl_verify_cert": True, "ssl_verify_identity": True}
        clean = db._connector_config_without_ssl(cfg)
        self.assertEqual(clean, {"host": "h"})
        self.assertIn("ssl_ca", cfg)

    def test_timed_logs_and_propagates(self):
        with self.assertRaises(ValueError):
            with db.timed("x"):
                raise ValueError()


if __name__ == "__main__":
    unittest.main()
