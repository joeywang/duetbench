"""Local synthetic smoke test. Requires PostgreSQL 18 and 19 binaries."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from contextlib import ExitStack

import psycopg


def main():
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    with tempfile.TemporaryDirectory(dir=env.get("TMPDIR")) as tmp, ExitStack() as stack:
        root = Path(tmp)
        for version, side in [(18, "BASELINE"), (19, "CANDIDATE")]:
            bin_dir = Path(f"/usr/lib/postgresql/{version}/bin")
            sock = root / str(version)
            sock.mkdir(mode=0o700)
            data = sock / "db"
            subprocess.run([bin_dir / "initdb", "-D", data, "--auth=trust", "--no-sync",
                            "-U", "admin", "-E", "UTF8"], check=True, env=env, stdout=subprocess.DEVNULL)
            ctl = [bin_dir / "pg_ctl", "-D", data, "-w"]
            subprocess.run(ctl + ["-l", sock / "log", "-o", f"-k {sock} -c listen_addresses=''", "start"],
                           check=True, env=env)
            stack.callback(subprocess.run, ctl + ["stop", "-m", "fast"], check=True, env=env)
            dsn = f"host={sock} dbname=postgres user="
            with psycopg.connect(dsn + "admin") as db:
                db.execute("CREATE ROLE reader LOGIN")
                db.execute("CREATE TABLE items (id int PRIMARY KEY, label text)")
                db.execute("INSERT INTO items VALUES (5, 'same'), (8, 'same')")
                db.execute("GRANT SELECT ON items TO reader")
            env["DUET_" + side] = dsn + "reader"

        def check(sql, expected, *options):
            path = root / "templates.json"
            path.write_text(json.dumps({"lookup": sql}))
            result = subprocess.run([sys.executable, "duet.py", path, "trace.json", *options],
                                    env=env, capture_output=True, text=True)
            assert result.returncode == expected, result
            assert "PRIVATE_VALUE" not in result.stdout + result.stderr
            if expected != 2:
                report = json.loads(result.stdout)
                print(report)
                return report["operations"]["lookup"]

        sql = "SELECT label FROM items WHERE id = %s"
        assert check(sql, 0)["matched"] == 2
        opts = ("--queue-depth","8","--workers","2")
        assert check(sql, 0, *opts)["matched"] == 2
        slow = check("SELECT %s, pg_sleep(CASE WHEN current_setting('server_version_num')::int >= 190000 THEN 3 ELSE 0 END)",1,*opts)
        assert slow["candidate"]["errors"] == 2 and slow["baseline"]["errors"] == 0
        with psycopg.connect(dsn + "admin") as db:
            db.execute("UPDATE items SET label = 'PRIVATE_VALUE' WHERE id = 8")
        assert check(sql, 1)["different"] == 1
        assert check("SELECT %s / 0", 1)["baseline"]["errors"] == 2
        env["DUET_CANDIDATE"] = dsn + "admin"
        check(sql, 2)
        check(sql, 2, *opts)
        print("PASS: match, drift, errors, superuser rejection")


if __name__ == "__main__":
    main()