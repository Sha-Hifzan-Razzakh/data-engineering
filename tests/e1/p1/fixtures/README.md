# Test fixtures

`ecb_exr_2026q4.csv` mimics the ECB Data Portal `format=csvdata` layout
(`KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE,OBS_STATUS`)
for USD and CZK against EUR, 2026-11-23 to 2026-12-31. The values are synthetic test numbers,
not real ECB rates. ECB working days only: no weekends, no 25 or 26 December. One row has an
empty `OBS_VALUE`, which the parser must skip.
