 'use strict';

 const { threadId } = require('node:worker_threads');
 const { kCancellationAware } = require('../../dist/symbols');

 async function renderGraph (input, context) {
   const options = input ?? {};
   const chunks = Number(options.chunks ?? 500);
   const workPerChunk = Number(options.workPerChunk ?? 2000);
   const yieldEvery = Number(options.yieldEvery ?? 4);
   const signal = context?.signal;

   let checksum = 0;
   let processedChunks = 0;

   for (let chunk = 0; chunk < chunks; chunk += 1) {
     if (signal?.aborted === true) {
       const error = new Error('graph computation was canceled');
       error.name = 'AbortError';
       throw error;
     }

     for (let step = 0; step < workPerChunk; step += 1) {
       checksum = (checksum + Math.sqrt(step + chunk + 1)) | 0;
     }
     processedChunks += 1;

     if (yieldEvery > 0 && chunk % yieldEvery === 0) {
       await new Promise(resolve => setImmediate(resolve));
     }
   }

   return { threadId, checksum, processedChunks };
 }

 renderGraph[kCancellationAware] = true;
 module.exports = renderGraph;
