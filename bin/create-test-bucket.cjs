// Create the integration-test bucket on the local S3 server (MinIO in CI).
// MinIO's `mc` client is no longer downloadable (dl.min.io answers 410), so
// the bucket is created with a signed PUT through aws4fetch, a dependency.
if (!globalThis.crypto) globalThis.crypto = require('node:crypto').webcrypto;
const { AwsClient } = require('aws4fetch');

const endpoint = process.env.S3_ENDPOINT || 'http://localhost:9000';
const bucket = process.env.S3_BUCKET || 'konserve-test';
const client = new AwsClient({
  accessKeyId: process.env.S3_ACCESS_KEY || 'minioadmin',
  secretAccessKey: process.env.S3_SECRET || 'minioadmin',
  service: 's3',
  region: process.env.S3_REGION || 'us-east-1',
});

client.fetch(`${endpoint}/${bucket}`, { method: 'PUT' }).then(async (r) => {
  // 409: the bucket already exists, which is what we want
  if (r.ok || r.status === 409) {
    console.log(`bucket ${bucket}: ${r.status}`);
  } else {
    console.error(`creating bucket ${bucket} failed: ${r.status} ${await r.text()}`);
    process.exit(1);
  }
}).catch((e) => { console.error(e); process.exit(1); });
