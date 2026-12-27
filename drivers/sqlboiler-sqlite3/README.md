# sqlboiler-sqlite3

## Configuration

```toml
# Absolute path is recommended since the location
# sqlite3 is being run can change.
# For example generation time and model test time.
[sqlite3]
dbname = "/path/to/file"
```

## Automatic timestamps

SQLite `TIME` columns map to `string` or `null.String`. When used as
automatic creation or update columns, they store the time of day as
`HH:MM:SS` in the location configured with `boil.SetLocation`.
Use `DATETIME` or `TIMESTAMP` if you also need the date.
