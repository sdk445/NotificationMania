
import { Coordinator } from './coordinator';

async function run() {
    const coordinator = new Coordinator();
    coordinator.start();

    process.on('SIGINT', async () => {
        console.log('\nSIGINT received');
        await coordinator.stop();
        process.exit(0);
    });

    process.on('SIGTERM', async () => {
        console.log('\nSIGTERM received');
        await coordinator.stop();
        process.exit(0);
    });

    // Auto stop
    setTimeout(async () => {
        console.log('\nDemo time limit reached');
        await coordinator.stop();
        process.exit(0);
    }, 30000);
}

run().catch((err) => {
    console.error(err);
    process.exit(1);
});
