import { Worker } from 'worker_threads';
import * as path from 'path';
import { JobQueue } from './jobQueue';
import { Producer } from './producer';
import { config } from './config';

interface WorkerInfo {
    worker: Worker;
    id: number;
    jobsProcessed: number;
}

export class Coordinator {
    private sharedBuffer: SharedArrayBuffer;
    private jobQueue: JobQueue;
    private workers: WorkerInfo[] = [];
    private producer: Producer;
    private statsInterval?: NodeJS.Timeout;

    constructor() {
        const bufferSize = 16 + (config.MAX_JOBS * config.JOB_SIZE);
        this.sharedBuffer = new SharedArrayBuffer(bufferSize);

        this.jobQueue = new JobQueue(this.sharedBuffer);
        this.jobQueue.init();

        this.producer = new Producer(this.jobQueue);
    }

    start(): void {
        console.log('System starting');
        console.log(`Workers: ${config.WORKER_COUNT}`);
        console.log(`Max queue: ${config.MAX_JOBS}`);
        console.log(`Interval: ${config.JOB_GENERATION_INTERVAL}ms`);
        console.log('');

        this.spawnWorkers();

        this.producer.start();

    }

    private spawnWorkers(): void {
        const workerPath = path.join(__dirname, 'worker.js');

        for (let i = 0; i < config.WORKER_COUNT; i++) {
            const worker = new Worker(workerPath, {
                workerData: {
                    sharedBuffer: this.sharedBuffer,
                    workerId: i + 1
                }
            });

            const workerInfo: WorkerInfo = {
                worker,
                id: i + 1,
                jobsProcessed: 0
            };

            worker.on('message', (message) => {
                if (message.type === 'job_complete') {
                    workerInfo.jobsProcessed = message.jobsProcessed;
                }
            });

            worker.on('err', (err) => {
                console.error(`[WORKER-${workerInfo.id}] err:`, err);
            });

            worker.on('exit', (code) => {
                if (code !== 0) {
                    console.error(`[WORKER-${workerInfo.id}] Exited with code ${code}`);
                }
            });

            this.workers.push(workerInfo);
        }

        console.log(`${config.WORKER_COUNT} workers`);
    }


    private displayStats(): void {
        const totalProcessed = this.workers.reduce((sum, w) => sum + w.jobsProcessed, 0);
        const producerStats = this.producer.getStats();
        const queueSize = this.jobQueue.size();

        console.log('\n---');
        console.log('Stats:');
        console.log(`Generated:  ${producerStats.totalJobsGenerated}`);
        console.log(`Processed:  ${totalProcessed}`);
        console.log(`Queue:      ${queueSize}/${config.MAX_JOBS}`);
        console.log(`Pending:    ${producerStats.totalJobsGenerated - totalProcessed}`);
        console.log('Workers:');
        this.workers.forEach(w => {
            console.log(`   Worker-${w.id}: ${w.jobsProcessed} jobs processed`);
        });
        console.log('---\n');
    }

    async stop(): Promise<void> {
        console.log('STOP');

        this.producer.stop();

        if (this.statsInterval) {
            clearInterval(this.statsInterval);
        }

        const stopPromises = this.workers.map(workerInfo => {
            return new Promise<void>((resolve) => {
                workerInfo.worker.once('message', (message) => {
                    if (message.type === 'stopped') {
                        resolve();
                    }
                });
                workerInfo.worker.postMessage('stop');
            });
        });

        await Promise.all(stopPromises);

        await Promise.all(this.workers.map(w => w.worker.terminate()));

        this.displayStats();

        console.log('STOP');
    }
}
