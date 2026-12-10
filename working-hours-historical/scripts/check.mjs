import { readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import assert from 'node:assert/strict';
const root = new URL('../', import.meta.url);
const raw=readFileSync(new URL('archive/table-3.csv',root));
assert.equal(createHash('sha256').update(raw).digest('hex'),'e4a72b073fc7272a4b41c40443def16683da97cf65aee9ed06691e5da6cbaf98');
const table=raw.toString().trim().split('\n').map(l=>l.split(','));
const years=table.shift().slice(1).map(Number);
const lines=readFileSync(new URL('data/working-hours.csv',root),'utf8').trim().split('\n').map(l=>l.split(','));
assert.equal(lines.shift().join(),'country,year,observation_year,annual_working_hours,predicted,source');
assert.equal(lines.length,182);
const cells=new Map();
const predicted=new Set(['Australia','Belgium','Ireland','Italy','Netherlands','Spain','Switzerland']);
for(const r of lines){
 assert.equal(r.length,6);
 const [country,year,obs,hours,flag,source]=r;
 const key=country+':'+year; assert(!cells.has(key)); cells.set(key,Number(hours));
 assert.equal(Number(obs),country==='Spain' && year==='1938'?1936:Number(year));
 assert.equal(flag,String(year==='1913' && predicted.has(country)));
 assert.equal(source,'Huberman & Minns (2007) Table 3');
}
for(const [label,...values] of table){
 const country=({'U.K.':'United Kingdom','U.S.':'United States'})[label]??label;
 values.forEach((v,i)=>assert.equal(cells.get(country+':'+years[i]),Number(v)));
}
assert.equal(cells.get('Belgium:1870'),3483);
assert.equal(cells.get('Canada:1870'),2845);
assert.equal(cells.get('United States:1870'),3096);
assert.equal(cells.get('Netherlands:2000'),1352);
console.log('PASS: 182 source values, unique keys, observation years, prediction flags and frozen snapshot fingerprint.');
