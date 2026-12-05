# data/

Dataset files go here (not in git, too big). The client container sees this folder as `/local-data`.

- One folder per size: `1gb/`, `5gb/`, `10gb/` (several CSV part files per folder are fine)
- No file or folder names starting with `_` or `.` (MapReduce skips them as hidden files)
- Load into HDFS: `cd cluster && ./scripts/load-data.sh 5gb /data/5gb`
