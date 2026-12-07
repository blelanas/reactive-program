const baseURL = 'http://localhost:4000';
const TOTAL = Number(process.argv[2] || 200); // Task 2: try 2000 (start server with PAGES=2000)

async function naiveParallelCrawler() {
    const startTime = Date.now();

    try {
        const requests = [];

        for (let i = 0; i < TOTAL; i++) {
            requests.push(
                fetch(`${baseURL}/${i}`)
            );
        }

        const responses = await Promise.all(requests);

        for (let i = 0; i < responses.length; i++) {
            await responses[i].text();
            if (TOTAL <= 200) console.log(`Fetched page ${i}`);
        }

    } catch (error) {
        console.log(`Crawler failed: ${error.message} ${error.cause?.code ?? ''}`);
    }

    const endTime = Date.now();

    console.log(`\nCrawling completed! (${TOTAL} pages)`);
    console.log(`Total time: ${(endTime - startTime) / 1000} seconds`);
}

naiveParallelCrawler();