INSERT INTO dbckwork.bronze.customers
(SELECT * FROM STREAM read_files(
  "/Volumes/dbckwork/aibiwork/datafiles/csv/customers/*.csv",
  format => "csv",
  schemalocation => "/Volumes/dbckwork/aibiwork/aibiwork/schemas")
)