Fixed `Flush()` and `Close()` hanging with `paranoid_checks=false` after a blob direct write file failed to sync or to seal. The DB now stops with a background error and must be reopened.
