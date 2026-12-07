const baseURL = 'http://localhost:4000';

async function sequentialCrawler() {
    const startTime = Date.now();

    for (let i = 0; i < 200; i++) {
        try {
            const response = await fetch(`${baseURL}/${i}`);

            if (!response.ok) {
                throw new Error(`HTTP error: ${response.status}`);
            }

            await response.text();

            console.log(`Fetched page ${i}`);

        } catch (error) {
            console.log(`Error fetching page ${i}: ${error.message}`);
        }
    }

    const endTime = Date.now();

    console.log('\nCrawling completed!');
    console.log(`Total time: ${(endTime - startTime) / 1000} seconds`);
}

sequentialCrawler();