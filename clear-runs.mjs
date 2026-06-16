// One-off: clear persisted E2E perf runs (PerfRun collection).
import 'dotenv/config';
import mongoose from 'mongoose';

const url = process.env.MONGODB_URL;
if (!url) {
  console.error('MONGODB_URL not set');
  process.exit(1);
}

await mongoose.connect(url);
const col = mongoose.connection.collection('perfruns');
const before = await col.countDocuments();
const { deletedCount } = await col.deleteMany({});
const after = await col.countDocuments();
console.log(JSON.stringify({ before, deletedCount, after }));
await mongoose.connection.close();
