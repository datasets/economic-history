// Frozen factual transcription of Huberman & Minns (2007), Table 3, p.548.
// Source: https://personal.lse.ac.uk/minns/Huberman_Minns_EEH_2007.pdf
// Retrieved 2026-12-10. Paper: Elsevier, all rights reserved; compilation: PDDL-1.0.
import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
const root = dirname(fileURLToPath(import.meta.url));
const table = readFileSync(join(root, 'archive/table-3.csv'), 'utf8').trim().split('\n').map(line => line.split(','));
const years = table.shift().slice(1).map(Number);
if (years.join() !== '1870,1880,1890,1900,1913,1929,1938,1950,1960,1973,1980,1990,2000' || table.length !== 14) throw Error('Unexpected snapshot dimensions');
const predicted = new Set(['Belgium', 'Ireland', 'Italy', 'Netherlands', 'Spain', 'Switzerland', 'Australia']);
const names = { 'U.K.': 'United Kingdom', 'U.S.': 'United States' };
const seen = new Set();
const rows = [];
for (const [label, ...values] of table) {
  const country = names[label] ?? label;
  if (!country || seen.has(country) || values.length !== years.length) throw Error('Invalid country row');
  seen.add(country);
  for (let i=0; i<years.length; i++) {
    if (!/^\d+$/.test(values[i])) throw Error('Invalid hours');
    const year = years[i];
    rows.push([country, year, country === 'Spain' && year === 1938 ? 1936 : year, Number(values[i]), year === 1913 && predicted.has(country), 'Huberman & Minns (2007) Table 3']);
  }
}
rows.sort((a,b) => a[0].localeCompare(b[0], 'en') || a[1]-b[1]);
mkdirSync(join(root,'data'), {recursive:true});
writeFileSync(join(root,'data/working-hours.csv'), 'country,year,observation_year,annual_working_hours,predicted,source\n' + rows.map(row=>row.join(',')).join('\n')+'\n');
console.log(`Built ${rows.length} observations from the frozen Table 3 snapshot.`);

const endpoints = [...seen].sort().map(country => [country, rows.find(r=>r[0]===country && r[1]===1870)[3], rows.find(r=>r[0]===country && r[1]===2000)[3]]);
const x = value => 175 + Number(value) / 4000 * 505;
let svg = `<svg xmlns="http://www.w3.org/2000/svg" width="800" height="570" viewBox="0 0 800 570" role="img" aria-labelledby="title desc"><title id="title">Annual working hours fell between 1870 and 2000</title><desc id="desc">Endpoints for fourteen countries from Huberman and Minns Table 3. Earlier and later source definitions differ.</desc><rect width="800" height="570" fill="white"/><g font-family="Arial,sans-serif" font-size="13" fill="#222"><text x="24" y="28" font-size="20">Annual working hours, 1870 and 2000</text><text x="24" y="51">1870: orange · 2000: blue · hours per worker per year</text>`;
for (let value=0;value<=4000;value+=1000) svg += `<path d="M${x(value)} 70V500" stroke="#e5e7eb"/><text x="${x(value)}" y="520" text-anchor="middle">${value}</text>`;
endpoints.forEach(([country,start,end],i) => {const y=88+i*29; svg += `<text x="165" y="${y+4}" text-anchor="end">${country}</text><path d="M${x(end)} ${y}H${x(start)}" stroke="#b8bec7" stroke-width="3"/><circle cx="${x(start)}" cy="${y}" r="5" fill="#b45309"/><circle cx="${x(end)}" cy="${y}" r="5" fill="#0369a1"/><text x="${x(start)+9}" y="${y+4}" fill="#92400e">${start}</text><text x="${x(end)-9}" y="${y+4}" text-anchor="end" fill="#075985">${end}</text>`;});
svg += '<text x="24" y="551" font-size="11">Source: Huberman &amp; Minns (2007), Table 3. Population definitions change across the series.</text></g></svg>\n';
writeFileSync(join(root,'working-hours.svg'),svg);
