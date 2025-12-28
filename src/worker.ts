import { parentPort, workerData } from 'worker_threads';
import { JobQueue, Job } from './jobQueue';
import { JobType, Priority } from './config';

if (!parentPort) {
    throw new Error('NOT GOOD');
}

const { sharedBuffer, workerId } = workerData;

const jobQueue = new JobQueue(sharedBuffer);

let jobsProcessed = 0;
let isRunning = true;

function getJobTypeName(type: number): string {
    const typeMap: Record<number, string> = {
        [JobType.EMAIL]: 'EMAIL',
        [JobType.SMS]: 'SMS',
        [JobType.PUSH]: 'PUSH',
        [JobType.WEBHOOK]: 'WEBHOOK'
    };
    return typeMap[type] || 'UNKNOWN';
}

function getPriorityName(priority: number): string {
    const priorityMap: Record<number, string> = {
        [Priority.LOW]: 'LOW',
        [Priority.MEDIUM]: 'MEDIUM',
        [Priority.HIGH]: 'HIGH',
        [Priority.URGENT]: 'URGENT'
    };
    return priorityMap[priority] || 'UNKNOWN';
}

function processJob(job: Job): void {
    const typeName = getJobTypeName(job.type);
    const priorityName = getPriorityName(job.priority);

    console.log(`[WORKER-${workerId}] Processing ${typeName} (${priorityName})`);

    switch (job.type) {
        case JobType.EMAIL:
            console.log(`Email: ${job.payload.to}, Subject: ${job.payload.subject}`);
            break;

        case JobType.SMS:
            console.log(`SMS: ${job.payload.to}, Message: ${job.payload.message}`);
            break;

        case JobType.PUSH:
            console.log(`Push: ${job.payload.deviceId}, Title: ${job.payload.title}`);
            break;

        case JobType.WEBHOOK:
            console.log(`Webhook: ${job.payload.url}`);
            break;
    }

    const processingTime = Math.random() * 500 + 100;
    const startTime = Date.now();
    while (Date.now() - startTime < processingTime) {
    }

    jobsProcessed++;
    console.log(`[WORKER-${workerId}] Completed ${job.payload.id} ,Total: ${jobsProcessed}`);

    parentPort!.postMessage({
        type: 'job_complete',
        workerId,
        jobId: job.payload.id,
        jobsProcessed
    });
}

function workerLoop(): void {
    if (!isRunning) {
        return;
    }

    const job = jobQueue.dequeue();

    if (job) {
        processJob(job);
    } else {
        setTimeout(() => workerLoop(), 100);
        return;
    }

    setImmediate(() => workerLoop());
}

parentPort.on('message', (message) => {
    if (message === 'stop') {
        isRunning = false;
        console.log(`[WORKER-${workerId}] Stopping. Processed ${jobsProcessed} jobs.`);
        parentPort!.postMessage({ type: 'stopped', workerId, jobsProcessed });
    }
});

console.log(`[WORKER-${workerId}] Started`);
workerLoop();
