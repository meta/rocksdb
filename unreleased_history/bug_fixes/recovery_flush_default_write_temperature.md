Fixed `default_write_temperature` not applying to SST files written by flushes during WAL recovery in `DB::Open()`. Those files were written and recorded with `Temperature::kUnknown`.
