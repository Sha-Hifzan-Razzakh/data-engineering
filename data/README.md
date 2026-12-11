# data/

Local sample and scratch data. Everything in this folder except this file is git-ignored.

## Berka (PKDD'99 Czech bank) for Epic 1

The replay (`e1/replay`) needs the eight `.asc` files: `account`, `card`, `client`, `disp`,
`district`, `loan`, `order`, `trans`. They are not committed (`trans.asc` is 69 MB).

```bash
# one public mirror of the original PKDD'99 files
git clone --depth 1 https://github.com/jlacko/berka-dataset data/berka

export E1BANK_DSN=postgresql://e1bank:change-me@localhost:5432/e1bank
python -c 'import os; from de_core.state import migrate; migrate.upgrade(os.environ["E1BANK_DSN"])'
python -m e1.replay.cli init --data-dir data/berka
python -m e1.replay.cli advance --days 30
python -m e1.replay.cli status
```

Once PR-04 wires the sub-apps into the `engine` CLI these become `engine db upgrade` and
`engine replay init|advance|status`.

Expected counts: 77 districts, 4,500 accounts, 5,369 clients and dispositions, 6,471 standing
orders, 1,056,320 transactions, 682 loans, 892 cards. Dates are shifted by 28 years
(1993-01-01 to 1998-12-31 becomes 2021-01-01 to 2026-12-31). The full replay test runs with
`BERKA_DATA_DIR=data/berka pytest --run-slow tests/e1/replay/test_full_data.py`.
