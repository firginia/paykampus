const base = `http://localhost:${process.env.PORT || 4100}`;
const post = (p, b) => fetch(base + p, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(b) });
const fac = ['Teknik', 'Ekonomi', 'Hukum', 'Kedokteran', 'MIPA', 'Sastra'];
const merchants = [['Kantin Pusat', 'Makanan'], ['Kopi Kampus', 'Makanan'], ['Fotokopi Cepat', 'Alat Tulis'],
  ['Toko Buku Mahasiswa', 'Alat Tulis'], ['Parkir Gedung A', 'Transportasi'], ['Koperasi Mahasiswa', 'Kebutuhan']];
(async () => {
  for (const [i, m] of merchants.entries()) await post('/merchants', { id: i + 1, name: m[0], category: m[1] });
  for (let i = 1; i <= 100; i++) await post('/wallets', { id: i, owner: `Mahasiswa ${i}`, faculty: fac[i % fac.length], balance: 500000 });
  for (let k = 0; k < 80; k++)
    await post('/pay', { wallet_id: 1 + Math.floor(Math.random() * 100), merchant_id: 1 + Math.floor(Math.random() * 6), amount: 5000 + Math.floor(Math.random() * 45000) });
  console.log('seed selesai');
})();
