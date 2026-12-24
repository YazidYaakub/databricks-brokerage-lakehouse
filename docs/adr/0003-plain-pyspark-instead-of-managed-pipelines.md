# Plain PySpark jobs instead of managed pipelines

The layers are written as plain PySpark (Auto Loader for reading new files, Delta `MERGE` for applying changes) rather than as Lakeflow Declarative Pipelines, Databricks' managed pipeline framework. In particular, Account changes are applied with a hand-written `MERGE` ordered by sequence number, including deletes, instead of the built-in AUTO CDC, which exists only inside managed pipelines.

The managed framework would be shorter, but it hides most of the Spark code, and showing that code is the point of the project. The README names the managed alternative and when it would be the better choice.
