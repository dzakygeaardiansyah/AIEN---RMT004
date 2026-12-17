# Sample NL-to-SQL validation questions

Run these questions in the supplied UI after configuring the Engine to use the local Gold database:

1. What is total net revenue by sales channel?

Expected SQL must read only `gold.*`. Compare query results with the corresponding Gold rows and the `ops.quality_checks` reconciliation record.
