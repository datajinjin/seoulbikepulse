select *
from {{ ref('core_snapshots') }}
where parking_bike_cnt < 0
   or parking_bike_cnt > rack_total_cnt
   or rack_total_cnt <= 0
