const assert = require('node:assert/strict')
const path = require('node:path')
const esbuild = require('esbuild')

const result = esbuild.buildSync({
  entryPoints: [path.resolve(__dirname, '../lib/recent-venue-preview.ts')],
  bundle: true,
  platform: 'node',
  format: 'cjs',
  write: false,
})
const mod = { exports: {} }
new Function('module', 'exports', result.outputFiles[0].text)(mod, mod.exports)
const { showRecentVenueIconsFor } = mod.exports

assert.equal(showRecentVenueIconsFor('owner', 'owner'), true)
assert.equal(showRecentVenueIconsFor('tester', 'owner'), false)
assert.equal(showRecentVenueIconsFor(null, 'owner'), false)
assert.equal(showRecentVenueIconsFor('owner', undefined), false)
assert.equal(showRecentVenueIconsFor('owner', 'owner,tester'), false)
console.log('Recent venue icon account gate passed')
