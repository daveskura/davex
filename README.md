# davex

Explore and profile Postgres and MySQL databases from the command line: list schemas and tables, count rows, and see each column's sample values, number of different values, indexes and comments.

What it finds is kept in a local sqlite file, so you can look at it again without asking the server.

### Install

Python 3.7 or later is required.

```
pip install davex
```

### Use

```
py -m davex.run
```

The first time, give the database a name and its connection details. After that, pick it from the list. The menu then lets you:

- List schemas and tables, and pick one
- Count the rows in every table
- Show the details of a table
- Draw a bar chart of the different values in each column, as a count or as a percentage of the rows
- Empty the cache for this database

Showing a table's details reads the whole table once or more for each column, so it can be slow on a large one. For MySQL, the row counts of all tables are the server's own estimates. A table's details use an exact count.

### Other programs

```
py -m davex.help                          describe each program
py -m davex.SimpleAnalysis [schema]       count tables and rows without the menu
py -m davex.TableAnalysis                 analyze one table without the menu
py -m davex.sqliter "SELECT ..."          run a query on the cache
```

There are also `import`, `export` and `extract` programs for `sqlite`, `postgres` and `mysql`:

```
py -m davex.postgres_import people.csv people          load a csv file, creating the table if needed
py -m davex.postgres_import people.csv people True     replace the rows that are there
py -m davex.postgres_export people people.csv ,        save a table
py -m davex.postgres_extract "SELECT * FROM people" people.csv ,     save a query
```

### What is saved

The cache is `local_sqlite_db` in the folder you run from, or your saved sqlitedave database. It holds sample values from your tables, so treat it as private if your data is. Counting tables also writes the counts to `.tsv` files.

If you choose to save a connection, its details, including the password, go in a `.schemawiz_config` file in the same folder. Don't share that file.

### More

- [Changelog](https://github.com/daveskura/davex/blob/main/CHANGELOG.md)

### License

GNU General Public License v3. See [LICENSE](https://github.com/daveskura/davex/blob/main/LICENSE).
