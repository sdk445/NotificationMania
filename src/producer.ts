import { JobQueue, Job } from './jobQueue';
import { JobType, Priority, config } from './config';

interface EmailPayload {
    id: number;
    to: string;
    subject: string;
    body: string;
}

interface SMSPayload {
    id: number;
    to: string;
    message: string;
}

interface PushPayload {
    id: number;
    deviceId: string;
    title: string;
    message: string;
}

interface WebhookPayload {
    id: number;
    url: string;
    method: string;
    data: { event: string; id: number };
}

type JobPayload = EmailPayload | SMSPayload | PushPayload | WebhookPayload | { id: number };

export class Producer {
    private jobQueue: JobQueue;
    private running: boolean = false;
    private jobIdCounter: number = 0;
    private totalJobsGenerated: number = 0;
    private intervalId?: NodeJS.Timeout;

    constructor(jobQueue: JobQueue) {
        this.jobQueue = jobQueue;
    }

    private generateJob(): Job {
        const jobTypes = [JobType.EMAIL, JobType.SMS, JobType.PUSH, JobType.WEBHOOK];
        const priorities = [Priority.LOW, Priority.MEDIUM, Priority.HIGH, Priority.URGENT];

        const type = jobTypes[Math.floor(Math.random() * jobTypes.length)];
        const priority = priorities[Math.floor(Math.random() * priorities.length)];

        this.jobIdCounter++;

        return {
            type,
            priority,
            payload: this.createPayload(type, this.jobIdCounter)
        };
    }

    private createPayload(type: JobType, jobId: number): JobPayload {
        switch (type) {
            case JobType.EMAIL:
                return {
                    id: jobId,
                    to: `user${Math.floor(Math.random() * 1000)}@example.com`,
                    subject: `Notification #${jobId}`,
                    body: `This is notification message ${jobId}`
                };

            case JobType.SMS:
                return {
                    id: jobId,
                    to: `+91${Math.floor(Math.random() * 9000000000 + 1000000000)}`,
                    message: `SMS notification ${jobId}`
                };

            case JobType.PUSH:
                return {
                    id: jobId,
                    deviceId: `device_${Math.floor(Math.random() * 10000)}`,
                    title: `Alert #${jobId}`,
                    message: `Push notification ${jobId}`
                };

            case JobType.WEBHOOK:
                return {
                    id: jobId,
                    url: `/webhook/${jobId}`,
                    method: 'POST',
                    data: { event: 'notification', id: jobId }
                };

            default:
                return { id: jobId };
        }
    }

    private getJobTypeName(type: number): string {
        const typeMap: Record<number, string> = {
            [JobType.EMAIL]: 'EMAIL',
            [JobType.SMS]: 'SMS',
            [JobType.PUSH]: 'PUSH',
            [JobType.WEBHOOK]: 'WEBHOOK'
        };
        return typeMap[type] || 'UNKNOWN';
    }

    private getPriorityName(priority: number): string {
        const priorityMap: Record<number, string> = {
            [Priority.LOW]: 'LOW',
            [Priority.MEDIUM]: 'MEDIUM',
            [Priority.HIGH]: 'HIGH',
            [Priority.URGENT]: 'URGENT'
        };
        return priorityMap[priority] || 'UNKNOWN';
    }

    start(): void {
        this.running = true;
        console.log('Producer started');

        const produceLoop = (): void => {
            if (!this.running) {
                return;
            }
            // Generate a job
            const job = this.generateJob();
            const success = this.jobQueue.enqueue(job);

            if (success) {
                this.totalJobsGenerated++;
                const typeName = this.getJobTypeName(job.type);
                const priorityName = this.getPriorityName(job.priority);

                console.log(
                    `[PRODUCER] Job ${this.totalJobsGenerated}: Type=${typeName}, Priority=${priorityName}, ID=${job.payload.id}`
                );
            } else {
                console.log('[PRODUCER] Queue full');
            }

            // Schedule next job generation
            this.intervalId = setTimeout(produceLoop, config.JOB_GENERATION_INTERVAL);
        };
        produceLoop();
    }

    stop(): void {
        this.running = false;
        if (this.intervalId) {
            clearTimeout(this.intervalId);
        }
        console.log(`[PRODUCER] Stopped. Generated: ${this.totalJobsGenerated}`);
    }

    getStats(): { totalJobsGenerated: number; running: boolean } {
        return {
            totalJobsGenerated: this.totalJobsGenerated,
            running: this.running
        };
    }
}
