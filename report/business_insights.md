# Business insights (Member 4)

We analysed the saved **1 GB reference outputs** for Tasks A-D, using the taxi-zone
lookup to label locations. The first four input parts contain **11,441,977 trips**
from the January-April 2022 source files (April is partial); the task rules retain
valid anomalies, including out-of-period timestamps. These findings describe this
time-ordered subset rather than all NYC taxi activity. The reference outputs are
shared analytical inputs, not outputs claimed to have been produced directly by
the RDD implementation.

![Task A: top pickup and drop-off zones among trips longer than 20 miles](../results/insights/task_a_long_trips.png)

**Figure A. Top eight pickup and drop-off zones for trips with recorded distance
greater than 20 miles, 1 GB subset.** All eight Task A part files were combined;
percentages use all 102,238 long trips. The panels use separate count scales.

JFK Airport accounts for **73,726 long-trip pickups (72.11%)**, indicating that
airport-origin trips dominate this category in the subset. The leading drop-off
category is **Outside of NYC (12,320; 12.05%)**, followed by **JFK Airport (10,854;
10.62%)**. Recorded distances include extreme anomalies (maximum 348,798.53 miles),
so these figures compare trip counts rather than treating the distances as
reliable measures of travel length.

![Task B: hourly trip counts and average fares and recorded tips](../results/insights/task_b_hourly_patterns.png)

**Figure B. Trip count and average fare/recorded tip by pickup hour, 1 GB subset.**
Hours use NYC local time and are pooled across all included days.

The busiest pickup hour is **18:00-18:59 (829,837 trips)**, while **04:00-04:59
(58,688)** is the quietest. Average fare and recorded tip both peak at
**05:00-05:59 ($19.88 and $3.21 respectively)**, showing that the highest average
amounts occur at a different time from peak demand. The tip field excludes cash
tips, and its average is across all included trips rather than only tipped trips;
it should not be interpreted as total tipping behaviour or a tip percentage.

![Task C: total recorded trip revenue by pickup borough and lookup category](../results/insights/task_c_borough_revenue.png)

**Figure C. Sum of total_amount by pickup borough/lookup category, 1 GB subset.**
All eight output categories are retained, including Unknown, N/A and EWR.

Manhattan contributes **$177,221,197.89 (77.21%)** of the **$229,534,482.83** total,
followed by Queens with **$45,048,364.33 (19.63%)**. Queens has a higher recorded
amount per trip (**$51.05**) than Manhattan (**$17.16**), despite its lower total
revenue, illustrating the difference between trip volume and average trip value.
Here revenue means the recorded `total_amount`, including applicable taxes,
tolls and fees; it does not measure operator profit.

![Task D: ten busiest directed pickup-to-drop-off zone pairs](../results/insights/task_d_busiest_routes.png)

**Figure D. Ten busiest directed routes by trip count, 1 GB subset.** Each
direction is counted separately; same-zone and unknown-zone pairs are retained.

**Upper East Side South -> Upper East Side North** is the busiest route
(**79,373 trips**), followed by the reverse direction (**67,579**). The third-ranked
pair is **264 -> 264 (58,185)**; zone 264 is `N/A` in the lookup and is displayed
as Unknown zone (264), highlighting a location-data limitation. A route here is
a pair of taxi zones, not a particular street itinerary.

Figures and derived numbers can be reproduced with
`python analysis/business_insights.py`; input paths and source hashes are recorded
in `results/insights/summary.json`. These descriptive charts are separate from
the runtime comparisons in RQ1 and RQ3. Their patterns suggest questions for
further analysis but do not establish causes.
