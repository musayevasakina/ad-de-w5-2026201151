# DECISIONS.md — ID: 2026201151

1. **Shuffle partitions = 8** (200 əvəzinə): 8 CPU nüvəsinə uyğun paralelizm, az overhead.
2. **Broadcast Join** (`F.broadcast(zones)`): kiçik `zones` cədvəli üçün `SortMergeJoin` əvəzinə seçildi.
3. **Partition açarı = `trip_date`**: `pickup_zone` skew yaratdığı üçün gün üzrə partition pruning seçildi.
