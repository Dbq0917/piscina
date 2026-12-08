/*
 * Dependency-free CPU-bound stand-in for an image resize task. It runs a
 * small nearest-neighbour downscale over a synthetic RGBA frame so pool
 * benchmarks exercise worker parallelism instead of only message overhead.
 * The work is deterministic and returns a small checksum (no buffers cross
 * the thread boundary).
 */
'use strict'

module.exports = ({ width = 256, height = 256, scale = 2 } = {}) => {
  const outWidth = Math.max(1, Math.floor(width / scale))
  const outHeight = Math.max(1, Math.floor(height / scale))
  let checksum = 0
  for (let y = 0; y < outHeight; y++) {
    const sourceY = y * scale
    for (let x = 0; x < outWidth; x++) {
      const sourceX = x * scale
      const pixel = ((sourceX * 31 + sourceY * 17 + (sourceX ^ sourceY)) & 255)
      checksum = (checksum + pixel * ((x + y) & 7)) | 0
    }
  }
  return { outWidth, outHeight, checksum }
}
