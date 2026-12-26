# Changelog

## 2.2.0

### Fixed
- The package holds only code. Earlier releases also packed sample data and saved connection files.
- `WithTruncate` is read from its own parameter. Before, giving `False` still deleted the rows in the table.
- "Empty local cache" works, and only removes what davex saved about that database. Before, it closed the program.
- The connection you picked is used throughout. Before, a name with capital letters was asked for its details again.
- MySQL indexes are shown. Before, they were blank for any column with fewer than five.
- Postgres indexes are matched by column. Before, `id` also matched an index on `customer_id`.
- Schema, table and column names with spaces, capitals, quotes or reserved words work.
- Empty tables, and Postgres `json` and other types that can't be compared, can be analyzed.
- Counting the tables in one schema no longer repeats the rows for the others, and a Postgres table that can't be read is skipped.
- Tables with the same number of rows each have their own number in the list.
- The charts use the same cache as the menu.
- `davex.TableAnalysis` and `davex.SimpleAnalysis` work on their own, and `davex.help` gives the right program names.
- A failed query no longer ends the menu.

### Changed
- Percentages use an exact row count.
- Needs the current sqlitedave, postgresdave, mysqldave and schemawizard packages.

### Other
- The license is GPL v3 throughout. The package details said MIT and the LICENSE file said GPL v2.
- The unfinished MySQL procedures are in the `sql` folder of the repository, and are no longer in the package.
- New README and tests.
