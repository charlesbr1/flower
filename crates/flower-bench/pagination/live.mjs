// End-to-end samples use the deployed Wasm app, real Raft apply notification,
// production TypeScript client, and the dispatch example's DOM rendering.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout as sleep } from "node:timers/promises";
import { org, fixtureParcel, provision } from "../../../examples/sql-pagination/node.mjs";
import { serve } from "../../../examples/sql-pagination/serve.mjs";
import { createClient } from "../../../sdk/typescript/dist/index.js";
const require=createRequire(new URL("../../../sdk/typescript/package.json",import.meta.url));
const {chromium}=require("playwright-core");
const count=Number(process.env.FLOWER_BENCH_ROWS || 2000);
const samples=Number(process.env.FLOWER_BENCH_REPEATS || 30);
const quantiles=x=>{
  const v=x.toSorted((a,b)=>a-b);
  return Object.fromEntries([50,95,99].map(q=>["p"+q,+v[Math.ceil(q*v.length/100)-1].toFixed(3)]));
};
const n=await provision({count,trace:true});
const app=await serve(n.endpoint);
const browser=await chromium.launch({executablePath:process.env.CHROME_BIN || undefined,headless:true,
  args:["--disable-renderer-backgrounding","--disable-background-timer-throttling","--disable-backgrounding-occluded-windows"]});
const results=[];
const args={driver:"Alice",org};
const client=createClient({endpoint:n.endpoint,db:"dispatch",module:"parcels",credentials:()=>n.tokens.Alice});
try {
  function cpu(){
    const t=execFileSync("ps",["-p",String(n.pid),"-o","time="],{encoding:"utf8"}).trim();
    return t.split(":").reduce((v,s)=>v*60+Number(s),0)*1000;
  }
  async function tab(pageNumber) {
    const p=await browser.newPage();
    await p.addInitScript(()=>{
      window.applied=new Map();window.painted=new Map();window.presentations=new Map();window.bytes=0;
      window.hasElementTiming=PerformanceObserver.supportedEntryTypes.includes("element");
      if(window.hasElementTiming) {
        window.elementObserver=new PerformanceObserver(list=>{
          for(const entry of list.getEntries()) {
            if(entry.name!=="text-paint" || !entry.identifier.startsWith("flower-page-")
                || entry.intersectionRect.width<=0 || entry.intersectionRect.height<=0) continue;
            const clock=t=>typeof t==="number" && t>0 ? performance.timeOrigin+t : null;
            window.presentations.set(entry.identifier.slice("flower-page-".length),{
              paint:clock(entry.paintTime),presentation:clock(entry.presentationTime),render:clock(entry.renderTime),
            });
          }
        });
        window.elementObserver.observe({type:"element",buffered:true});
      }
      for(const [event,map] of [["flower-page-applied",window.applied],["flower-page-rendered",window.painted]]){
        addEventListener(event,({detail})=>map.set(detail.revision,performance.timeOrigin+detail.at));
      }
      const original=globalThis.fetch;
      globalThis.fetch=async (...args)=>{
        const r=await original(...args);
        if(!r.headers.get("content-type")?.includes("text/event-stream"))return r;
        return new Response(r.body.pipeThrough(new TransformStream({transform(chunk,c){
          window.bytes+=chunk.byteLength;c.enqueue(chunk);
        }})),{headers:r.headers,status:r.status});
      };
    });
    await p.goto(app.url);await p.locator("#credential").fill(n.tokens.Alice);await p.locator("#connect").click();
    await p.waitForFunction(()=>window.painted.size>0);
    if(pageNumber!==1){
      await p.locator("#page").fill(String(pageNumber));await p.locator("#go").click();
      await p.waitForFunction(n=>Number(document.querySelector("#effective").textContent)===n,pageNumber);
    }
    await p.evaluate(()=>{window.bytes=0;window.applied.clear();window.painted.clear();window.presentations.clear()});
    return p;
  }
  for(const pages of [[1],[1,1,1,1],[1,2,3,4]]){
    const tabs=[];
    try {
      for(const page of pages) tabs.push(await tab(page));
      let start=cpu();
      const elapsed=[];
      for(let i=0;i<samples;i++){
        const change=fixtureParcel(count+1,"Alice","south");change.parcel.label=String(i);
        const t=performance.now();await n.update([change]);elapsed.push(performance.now()-t);
      }
      await sleep(200);
      const foreignBytes=await Promise.all(tabs.map(tab=>tab.evaluate(()=>window.bytes)));
      results.push({workload:"foreign",pages,wireBytes:foreignBytes,serverCpuMs:Math.round(cpu()-start),writerMs:quantiles(elapsed)});
      start=cpu();
      const applied=[],painted=[],writes=[],textPaint=[],textPresented=[],textRender=[];
      for(let i=0;i<samples;i++){
        // Each commit edits exactly one visible field in each distinct window.
        const changes=[...new Set(pages)].map(k=>{
          const change=fixtureParcel(1+(k-1)*25);change.parcel.label=`Edit ${i} in ${k}`;
          return change;
        });
        const t=performance.now();
        const {revision}=await n.update(changes);
        writes.push(performance.now()-t);
        const r=String(revision);
        await Promise.all(tabs.map(tab=>tab.waitForFunction(r=>window.painted.has(r),r,{timeout:10000})));
        // A pre-paint rAF is insufficient to identify compositor presentation.
        // Wait for the labelled cell from this revision; report absent samples explicitly.
        await Promise.all(tabs.map(async tab=>{
          try { await tab.waitForFunction(r=>!window.hasElementTiming || window.presentations.has(r),r,{timeout:1500}); }
          catch(e){if(e.name!=="TimeoutError") throw e;}
        }));
        const commit=n.commits.get(r);
        assert.ok(commit,`missing release-node commit trace for revision ${r}`);
        for(const tab of tabs){
          const [a,p,element]=await tab.evaluate(r=>[window.applied.get(r),window.painted.get(r),window.presentations.get(r)],r);
          if(element?.paint!=null)textPaint.push(element.paint-commit);
          if(element?.presentation!=null)textPresented.push(element.presentation-commit);
          if(element?.render!=null)textRender.push(element.render-commit);
          applied.push(a-commit);painted.push(p-commit);
        }
      }
      results.push({workload:"visible",pages,samples:applied.length,writerMs:quantiles(writes),
        commitToAppliedMs:quantiles(applied),commitToAnimationFrameMs:quantiles(painted),
        textTiming:{expected:applied.length,paintSamples:textPaint.length,presentationSamples:textPresented.length,
          renderSamples:textRender.length,commitToPaintMs:textPaint.length?quantiles(textPaint):null,
          commitToPresentationMs:textPresented.length?quantiles(textPresented):null,
          commitToRenderMs:textRender.length?quantiles(textRender):null},
        serverCpuMs:Math.round(cpu()-start),
        wireBytes:await Promise.all(tabs.map(tab=>tab.evaluate(()=>window.bytes)))});
    } finally {for(const p of tabs) await p.close();}
  }
  for (const situation of ["stable","first_attempt_changes","continuous_changes","slow_sink"]){
    let succeeded=0,abandoned=0,discarded=0,attempts=0,peakRss=0;
    const durations=[];
    for(let i=0;i<5;i++){
      let round=0;
      const t=performance.now();
      try{
        await client.exportSql("route",args,{pageSize:100,maxAttempts:3,begin:async()=>{
          ++attempts; ++round;
          let bytes=0;
          return {async append(rows){
            bytes+=Buffer.byteLength(JSON.stringify(rows));
            peakRss=Math.max(peakRss,process.memoryUsage().rss);
            if(situation==="continuous_changes" || (situation==="first_attempt_changes" && round===1)){
              const c=fixtureParcel(1);c.parcel.label=`export edit ${i}.${round}`;await n.update([c]);
            }
            if(situation==="slow_sink")await sleep(5);
          },async publish(){},async discard(){discarded+=bytes;}};
        }});
        succeeded++;
      }catch(e){if(e.cause?.code!=="cursor_restart")throw e;abandoned++;}
      durations.push(performance.now()-t);
    }
    results.push({workload:"export",situation,succeeded,abandoned,attempts,
      discardedJsonBytes:discarded,peakClientProcessRssBytes:peakRss,elapsedMs:quantiles(durations)});
  }
  const json=JSON.stringify({count,samples,node:process.version,browser:browser.version(),results},null,2)+"\n";
  if(process.env.FLOWER_BENCH_OUT)await writeFile(process.env.FLOWER_BENCH_OUT,json);else console.log(json);
} finally {await browser.close();await app.close();await n.close();}
