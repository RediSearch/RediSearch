# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from RLTest import Env
from common import *

def testGeoHset(env):
  conn = getConnectionByEnv(env)
  env.expect('FT.CREATE idx SCHEMA g GEO').ok()
  conn.execute_command('HSET', 'geo2', 'g', '1.23,4.56')
  conn.execute_command('HSET', 'geo3', 'g', '"1.23,4.56"')
  conn.execute_command('HSET', 'geo4', 'g', '\"1.23,4.56\"')
  conn.execute_command('HSET', 'geo5', 'g', '\\"1.23,4.56\\"')
  env.expect('FT.SEARCH', 'idx', '@g:[1.23 4.56 1 km]').equal([1, 'geo2', ['g', '1.23,4.56']])

def testGeoSortable(env):
  conn = getConnectionByEnv(env)
  env.expect('FT.CREATE idx SCHEMA location GEO SORTABLE').ok()
  conn.execute_command('HSET', 'geo2', 'location', '1.23,4.56')

  env.expect('ft.aggregate', 'idx', '*',
             'APPLY', 'geodistance(@location,1.25,4.5)', 'AS', 'distance',
             'GROUPBY', '1', '@distance').equal([1, ['distance', '7032.37']])

@skip(cluster=True)
def testGeoFtAdd(env):
  env.expect('FT.CREATE idx SCHEMA g GEO').ok()
  env.expect('FT.ADD', 'idx', 'geo1', '1', 'FIELDS', 'g', '1.23', '4.56').error().contains('Fields must be specified in FIELD VALUE pairs')
  env.expect('FT.ADD', 'idx', 'geo2', '1', 'FIELDS', 'g', '1.23,4.56').ok()
  env.expect('FT.ADD', 'idx', 'geo3', '1', 'FIELDS', 'g', '"1.23,4.56"').ok() # this is an error and won't index
  env.expect('FT.SEARCH', 'idx', '@g:[1.23 4.56 1 km]').equal([1, 'geo2', ['g', '1.23,4.56']])

def testGeoLong(env):
  conn = getConnectionByEnv(env)
  env.expect('FT.CREATE idx SCHEMA g GEO').ok()
  conn.execute_command('HSET', 'geo', 'g',  '1.2345678901234567890,4.5678901234567890')
  env.expect('FT.SEARCH', 'idx', '*').equal([1, 'geo', ['g', '1.2345678901234567890,4.5678901234567890']])
  env.expect('FT.SEARCH', 'idx', '@g:[1.23 4.56 2 km]').equal([1, 'geo', ['g', '1.2345678901234567890,4.5678901234567890']])

@skip(cluster=True)
def testGeoDistanceSimple(env):
  env.expect('ft.create', 'idx', 'schema', 'name', 'text', 'location', 'geo', 'hq', 'geo').ok()
  env.expect('HSET', 'geo1', 'location', '1.22,4.56', 'hq', '1.25,4.5').equal(2)
  env.expect('HSET', 'geo2', 'location', '1.24,4.56', 'hq', '1.25,4.5').equal(2)
  env.expect('HSET', 'geo3', 'location', '1.23,4.55', 'hq', '1.25,4.5').equal(2)
  env.expect('HSET', 'geo4', 'location', '1.23,4.57', 'hq', '1.25,4.5').equal(2)
  env.expect('FT.SEARCH', 'idx', '@location:[1.23 4.56 10 km]', 'nocontent').equal([4, 'geo1', 'geo2', 'geo3', 'geo4'])

  # documents with values out of range fail to index
  assertInfoField(env, 'idx', 'hash_indexing_failures', 0)
  env.expect('HSET', 'geo5', 'location', '181,4.56', 'hq', '1.25,4.5').equal(2)
  env.expect('HSET', 'geo6', 'location', '1.23,86', 'hq', '1.25,4.5').equal(2)
  assertInfoField(env, 'idx', 'hash_indexing_failures', 2)

  # querying for invalid value fails with a message
  env.expect('FT.SEARCH', 'idx', '@location:[1.23 4.56 -10 km]').error().contains('Invalid GeoFilter radius')
  env.expect('FT.SEARCH', 'idx', '@location:[181 4.56 10 km]').error().contains('Invalid GeoFilter lat/lon')
  env.expect('FT.SEARCH', 'idx', '@location:[1.23 86 10 km]').equal([0])
  # test profile
  env.cmd(config_cmd(), 'SET', '_PRINT_PROFILE_CLOCK', 'false')
  res = ['Type', 'GEO', 'Term', '1.23,4.55 - 1.24,4.56', 'Number of reading operations', 4, 'Estimated number of matches', 4]

  act_res = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '@location:[1.23 4.56 10 km]', 'nocontent')
  env.assertEqual(act_res[1][1][0][3], res)

  res = [4, ['distance', '5987.15'], ['distance', '6765.06'], ['distance', '7456.63'], ['distance', '8095.49']]

  # geodistance(@field,@field)
  env.expect('ft.aggregate', 'idx', '*',
             'LOAD', '2', '@location', '@hq',
             'APPLY', 'geodistance(@location,@hq)', 'AS', 'distance',
             'GROUPBY', '1', '@distance',
             'SORTBY', 2, '@distance', 'ASC').equal(res)

  # geodistance(@field,lon,lat)
  env.expect('ft.aggregate', 'idx', '*',
             'LOAD', '1', '@location',
             'APPLY', 'geodistance(@location,1.25,4.5)', 'AS', 'distance',
             'GROUPBY', '1', '@distance',
             'SORTBY', 2, '@distance', 'ASC').equal(res)

  # geodistance(@field,"lon,lat")
  env.expect('ft.aggregate', 'idx', '*',
             'LOAD', '1', '@location',
             'APPLY', 'geodistance(@location,"1.25,4.5")', 'AS', 'distance',
             'GROUPBY', '1', '@distance',
             'SORTBY', 2, '@distance', 'ASC').equal(res)

  # geodistance(lon,lat,lon,lat)
  env.expect('ft.aggregate', 'idx', '*',
             'LOAD', '1', '@location',
             'APPLY', 'geodistance(1.2,4.5,1.25,4.5)', 'AS', 'distance',
             'GROUPBY', '1', '@distance',
             'SORTBY', 2, '@distance', 'ASC').equal([1, ['distance', '5544.17']])

  # geodistance("lon,lat","lon,lat")
  env.expect('ft.aggregate', 'idx', '*',
             'LOAD', '1', '@location',
             'APPLY', 'geodistance("1.26,4.5","1.25,4.5")', 'AS', 'distance',
             'GROUPBY', '1', '@distance',
             'SORTBY', 2, '@distance', 'ASC').equal([1, ['distance', '1108.83']])

  # geodistance(lon,lat, @field)
  env.expect('ft.aggregate', 'idx', '*',
             'LOAD', '1', '@location',
             'APPLY', 'geodistance(1.25,4.5, @location)', 'AS', 'distance',
             'GROUPBY', '1', '@distance',
             'SORTBY', 2, '@distance', 'ASC').equal(res)

  # geodistance("lon,lat", @field)
  env.expect('ft.aggregate', 'idx', '*',
             'LOAD', '1', '@location',
             'APPLY', 'geodistance("1.25,4.5", @location)', 'AS', 'distance',
             'GROUPBY', '1', '@distance',
             'SORTBY', 2, '@distance', 'ASC').equal(res)

from hotels import hotels
def testGeoDistanceFile(env):
  env.expect('ft.create', 'idx', 'schema', 'name', 'text', 'location', 'geo').ok()

  con = env.getClusterConnectionIfNeeded()
  for i, hotel in enumerate(hotels):
    env.assertOk(con.execute_command('ft.add', 'idx', f'hotel{i}', 1.0, 'fields', 'name',
                  hotel[0], 'location', f'{hotel[2]},{hotel[1]}'))

  res = [102, ['distance', '0'], ['distance', '95.43'], ['distance', '399.66'], ['distance', '1896.44'],
               ['distance', '2018.14'], ['distance', '2073.48'], ['distance', '2640.42'],
               ['distance', '2715.46'], ['distance', '3657.74'], ['distance', '4047.96']]

  env.expect('ft.aggregate', 'idx', 'hilton',
              'LOAD', '1', '@location',
              'APPLY', 'geodistance(@location,-0.15036,51.50566)', 'AS', 'distance',
              'GROUPBY', '1', '@distance',
              'SORTBY', 2, '@distance', 'ASC').equal(res)

# causes server crash before MOD-5646 fix
@skip(cluster=True)
def testGeoOnReopen(env:Env):
  set_thread_gc_config(env, clean_threshold=0)
  set_thread_gc_config(env, run_interval=1000)
  env.expect('FT.CREATE', 'idx', 'SCHEMA', 'name', 'TEXT', 'location', 'GEO').ok()
  conn = getConnectionByEnv(env)

  n = 2000

  def loadDocs(num = len(hotels), offset = 0):
    for i in range(num):
      (hotel_name, lat, long) = hotels[(i + offset) % len(hotels)]
      conn.execute_command('HSET', i + offset, 'name', hotel_name, 'location', f'{long},{lat}')

  loadDocs(n)
  forceInvokeGC(env) # to ensure the timer is set
  loadDocs(n // 2) # overwriting half of the docs

  ids = set()
  def checkResults(res):
    for id in [int(r[1]) for r in res[1:]]:
      env.assertNotContains(id, ids, depth=1, message=f"Duplicate id {id} found in results")
      ids.add(id)

  res, cursor = conn.execute_command('FT.AGGREGATE', 'idx', '@location:[-0.15036 51.50566 10000 km]',
                                     'LOAD', 3, '@__key', 'AS', 'id',
                                     'WITHCURSOR', 'COUNT', 1000)
  checkResults(res)

  forceInvokeGC(env) # trigger the GC to clean all the overwritten docs

  while cursor != 0:
    res, cursor = conn.execute_command('FT.CURSOR', 'READ', 'idx', cursor)
    checkResults(res)

  env.assertEqual(len(ids), n)

@skip(cluster=True)
def testGeoLargeRadiusDecreaseStep(env):
  """Exercise the decrease_step path in geohashGetAreasByRadius.
  At high latitudes, longitude cells are physically compressed
  (cos(85°) ≈ 0.087), so a 620 km radius at lat=85 exceeds the
  east/west neighbor cell boundaries at step 3 (~45° cells =
  ~556 km physical width), triggering the step decrease."""
  conn = getConnectionByEnv(env)
  env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'GEO').ok()

  points = [
    ('doc1', '30.0,85.0'),   # at the query center
    ('doc2', '31.0,84.5'),   # very close to center
    ('doc3', '0.0,85.0'),    # ~288 km west, within radius
    ('doc4', '0.0,0.0'),     # equator, well outside radius
  ]
  for name, loc in points:
    conn.execute_command('HSET', name, 'g', loc)
  waitForIndex(env, 'idx')

  # 620 km radius at (30, 85): at step 3 (313-626 km range), east neighbor
  # far edge at 90° lon is ~556 km from center — less than 620 km radius,
  # so decrease_step triggers.
  res = env.cmd('FT.SEARCH', 'idx', '@g:[30.0 85.0 620 km]', 'NOCONTENT')
  env.assertGreaterEqual(res[0], 2, message=res)
  env.assertNotContains('doc4', res)

@skip(cluster=True)
def testGeoParseNaN(env):
  """NaN is rejected by Rust parseGeo (R64 rejects non-finite values),
  so documents with NaN coordinates fail to index."""
  conn = getConnectionByEnv(env)
  env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'GEO').ok()

  conn.execute_command('HSET', 'nan_lon', 'g', 'NaN,1.0')
  conn.execute_command('HSET', 'nan_lat', 'g', '1.0,NaN')
  conn.execute_command('HSET', 'nan_both', 'g', 'NaN,NaN')

  assertInfoField(env, 'idx', 'hash_indexing_failures', 3)

@skip(cluster=True)
def testGeoParseInfinity(env):
  """inf/-inf/infinity are rejected by Rust parseGeo (R64 rejects
  non-finite values), so documents with infinite coordinates fail to
  index."""
  conn = getConnectionByEnv(env)
  env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'GEO').ok()

  conn.execute_command('HSET', 'inf_lon', 'g', 'inf,1.0')
  conn.execute_command('HSET', 'neg_inf_lon', 'g', '-inf,1.0')
  conn.execute_command('HSET', 'inf_lat', 'g', '1.0,inf')
  conn.execute_command('HSET', 'infinity_lon', 'g', 'infinity,1.0')

  assertInfoField(env, 'idx', 'hash_indexing_failures', 4)

@skip(cluster=True)
def testGeoParseTrailingWhitespace(env):
  """Trailing whitespace after a coordinate value is accepted by Rust
  parseGeo (trim() strips it before parsing)."""
  conn = getConnectionByEnv(env)
  env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'GEO').ok()

  conn.execute_command('HSET', 'ws1', 'g', '1.23,4.56 ')
  conn.execute_command('HSET', 'ws2', 'g', '1.23, 4.56 ')

  assertInfoField(env, 'idx', 'hash_indexing_failures', 0)


@skip(cluster=True)
def testDialect1GeoQueryOnANonGeoFieldMatchesNothing(env):
    # DIALECT 2 rejects a geo filter on a non-GEO field. DIALECT 1 accepts it and it matches
    # nothing, also inside an intersection. A NUMERIC field's range tree holds plain numbers, which
    # the filter's geohash ranges used to be matched against.
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TAG', 'loc', 'GEO').ok()
    # `n` holds the geohash score of the query center, so matching the filter's geohash ranges
    # against the numeric tree would find the document.
    conn.execute_command('GEOADD', 'geohash_probe', 1, 1, 'p')
    center_score = conn.execute_command('ZSCORE', 'geohash_probe', 'p')
    conn.execute_command('DEL', 'geohash_probe')
    conn.execute_command('HSET', 'doc:1', 'n', center_score, 't', 'red', 'loc', '1,1')
    for field in ['n', 't']:
        env.expect('FT.SEARCH', 'idx', f'@{field}:[1 1 10 km]', 'DIALECT', 1).equal([0])
        env.expect('FT.SEARCH', 'idx', f'@{field}:[1 1 10 km] @loc:[1 1 10 km]',
                   'DIALECT', 1).equal([0])
    env.expect('FT.SEARCH', 'idx', '@loc:[1 1 10 km]', 'NOCONTENT', 'DIALECT', 1).equal([1, 'doc:1'])


@skip(cluster=True)
def testGeoFilterFeet(env):
    """Feet are converted to meters before testing decoded document coordinates."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'GEO').ok()
    conn.execute_command('HSET', 'near', 'g', '0.005,0')
    conn.execute_command('HSET', 'far', 'g', '0.01,0')
    for dialect in [1, 2]:
        env.expect('FT.SEARCH', 'idx', '@g:[0 0 2000 ft]',
                   'NOCONTENT', 'DIALECT', dialect).equal([1, 'near'])


@skip(cluster=True)
def testGeoFilterOverlongUnit(env):
    """A literal unit too long for the unit parser is rejected before evaluation."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'GEO').ok()
    env.expect('FT.SEARCH', 'idx', '@g:[0 0 1 abcdefghijklmnop]',
               'DIALECT', 2).error().contains('Invalid GeoFilter unit')


@skip(cluster=True)
def testGeoFilterBinaryLegacyNames(env):
    """Legacy field and unit arguments retain their C-string prefix semantics."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'GEO').ok()
    conn.execute_command('HSET', 'near', 'g', '0.005,0')
    conn.execute_command('HSET', 'far', 'g', '0.01,0')
    env.expect('FT.SEARCH', 'idx', '*', 'GEOFILTER', b'g\0suffix', 0, 0, 2000,
               b'FT\0suffix', 'NOCONTENT', 'DIALECT', 2).equal([1, 'near'])


@skip(cluster=True)
def testGeoFilterNaNParametersMatchNothing(env):
    """Nonfinite filter centers and NaN radii produce empty in-memory results."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'GEO').ok()
    conn.execute_command('HSET', 'doc', 'g', '1,2')
    for parameter in ['lon', 'lat', 'radius']:
        values = {'lon': '1', 'lat': '2', 'radius': '10'}
        values[parameter] = 'nan'
        env.expect('FT.SEARCH', 'idx', '@g:[$lon $lat $radius km]', 'PARAMS', 6,
                   'lon', values['lon'], 'lat', values['lat'], 'radius', values['radius'],
                   'NOCONTENT', 'DIALECT', 2).equal([0])


@skip(cluster=True)
def testGeoFilterInfiniteRadiusMatchesAll(env):
    """Positive infinity remains a valid radius spanning the whole geo index."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'GEO').ok()
    conn.execute_command('HSET', 'near', 'g', '1,2')
    conn.execute_command('HSET', 'far', 'g', '120,-60')
    env.expect('FT.SEARCH', 'idx', '@g:[1 2 $radius km]', 'PARAMS', 2,
               'radius', 'inf', 'NOCONTENT', 'DIALECT', 2).equal([2, 'near', 'far'])
    # The legacy GEOFILTER argument reads its radius through the shared
    # argument cursor, which must keep accepting infinity too.
    env.expect('FT.SEARCH', 'idx', '*', 'GEOFILTER', 'g', 1, 2, 'inf', 'km',
               'NOCONTENT').equal([2, 'near', 'far'])


@skip(cluster=True)
def testGeoFilterValidationPrecedenceAndCoordinateLimits(env):
    """GEO syntax checks the unit before the center, and the center before the radius."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'GEO').ok()
    for center in ['12 91', '12 -91', '-181 24']:
        env.expect('FT.SEARCH', 'idx', f'@g:[{center} 1 km]', 'DIALECT', 2).error().contains(
            'Invalid GeoFilter lat/lon')
    env.expect('FT.SEARCH', 'idx', '@g:[12 91 -1 bogus]', 'DIALECT', 2).error().contains(
        'Invalid GeoFilter unit')
    env.expect('FT.SEARCH', 'idx', '@g:[12 91 -1 km]', 'DIALECT', 2).error().contains(
        'Invalid GeoFilter lat/lon')
