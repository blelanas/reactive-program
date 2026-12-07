// worker-pool.js — fixed-size worker_threads pool with a FIFO job queue.
// If more /cpu calls arrive than there are workers, the extra jobs wait in `queue`
// (that queueing delay is what the lab hint warns about).
import { Worker } from 'node:worker_threads';

export class WorkerPool {
  constructor(file, size) {
    this.idle = [];
    this.queue = [];
    this.pending = new Map();   // job id -> { resolve, reject }
    this.nextId = 1;
    this.workers = Array.from({ length: size }, () => {
      const w = new Worker(file);
      w.on('message', ({ id, result }) => {
        this.pending.get(id).resolve(result);
        this.pending.delete(id);
        this.#release(w);
      });
      w.on('error', err => {
        for (const p of this.pending.values()) p.reject(err);
        this.pending.clear();
      });
      this.idle.push(w);
      return w;
    });
  }

  run(data) {
    return new Promise((resolve, reject) => {
      const id = this.nextId++;
      this.pending.set(id, { resolve, reject });
      const job = { id, ...data };
      const w = this.idle.pop();
      if (w) w.postMessage(job);
      else this.queue.push(job);
    });
  }

  #release(w) {
    const job = this.queue.shift();
    if (job) w.postMessage(job);
    else this.idle.push(w);
  }

  close() {
    return Promise.all(this.workers.map(w => w.terminate()));
  }
}
