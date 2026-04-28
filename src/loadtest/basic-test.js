const URL = 'http://localhost:3000/api/orders';

async function sendRequest(i) {
  try {
    const res = await fetch(URL, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        user_id: i,
        product_id: 1,
        quantity: 1,
      }),
    });

    const data = await res.text(); // safer than json() for debugging

    console.log(`Request ${i} → ${res.status}`);
  } catch (err) {
    console.error(`Request ${i} failed:`, err.message);
  }
}

async function runLoadTest() {
  const requests = [];

  for (let i = 1; i <= 50; i++) {
    requests.push(sendRequest(i)); // parallel
  }

  await Promise.all(requests);
  console.log('✅ Load test complete');
}

runLoadTest();