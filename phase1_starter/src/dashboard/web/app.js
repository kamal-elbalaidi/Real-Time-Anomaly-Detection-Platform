const $ = id => document.getElementById(id);
const metrics = {pm2_5:["PM2,5","#008677"],pm10:["PM10","#4476cd"],no2:["NO₂","#9260c5"],o3:["O₃","#cc782e"]};
let key="pm2_5", data, series, latest, pending, prediction;
const fmt=n=>Number.isFinite(n)?n.toFixed(1).replace(".",","):"—";
const time=t=>new Date(t).toISOString().slice(11,16);
const esc=s=>String(s).replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;");
const sum=(items,field)=>items.reduce((total,row)=>total+row[field],0);
function mean(items,k){
  const valid=items.filter(r=>Number.isFinite(r[k]));
  return valid.reduce((n,r)=>n+r[k]*r.count,0)/sum(valid,"count");
}
function plot(points,k,mini=false){
  const w=mini?140:$("chart").clientWidth,h=mini?50:$("chart").clientHeight;
  const l=mini?0:35,r=mini?0:17,b=mini?3:30;
  const max=Math.max(1,...points.map(p=>p[k]).filter(Number.isFinite));
  const top=mini?max:Math.ceil(max/4)*4;
  const x=i=>l+(w-l-r)*i/95, y=v=>h-b-(h-b-10)*v/top;
  const color=metrics[k][1],id=(mini?"mini":"main")+k;
  let svg='<svg aria-hidden="true" preserveAspectRatio="none" viewBox="0 0 '+w+' '+h+'"><defs><linearGradient id="'+id+'" x2="0" y2="1"><stop stop-color="'+color+'" stop-opacity=".23"/><stop offset="1" stop-color="'+color+'" stop-opacity=".01"/></linearGradient></defs>';
  if(!mini){
    for(let i=0;i<=4;i++){
      const v=top*i/4;
      svg+='<path stroke="#dfe8e5" stroke-dasharray="4 4" d="M'+l+' '+y(v)+'H'+(w-r)+'"/><text x="0" y="'+(y(v)+4)+'">'+v+'</text>';
    }
    const ticks=w<450?4:6;
    for(let i=0;i<=ticks;i++){
      const j=Math.round(95*i/ticks);
      svg+='<text text-anchor="middle" x="'+x(j)+'" y="'+(h-6)+'">'+time(points[j].t)+'</text>';
    }
  }
  let path="",first=0,dots="";
  points.forEach((p,i)=>{
    if(!Number.isFinite(p[k]))return;
    if(!path)first=x(i);
    path+=(path?" L":"M")+x(i)+" "+y(p[k]);
    if(!Number.isFinite(points[i+1]?.[k])){
      svg+='<path fill="url(#'+id+')" d="'+path+' V'+(h-b)+' H'+first+' Z"/><path d="'+path+'" stroke="'+color+'" stroke-width="2.4" stroke-linejoin="round" fill="none"/>';
      path="";
    }
    if(!mini&&(p.alerts||!Number.isFinite(points[i-1]?.[k]))){
      dots+='<circle cx="'+x(i)+'" cy="'+y(p[k])+'" r="4" stroke="white" stroke-width="1.5" fill="'+(p.alerts?"#e47938":color)+'"/>';
    }
  });
  return svg+dots+'</svg>';
}
function chart(){
  if(!series||$("content").hidden)return;
  $("chart").innerHTML=plot(series,key)+'<div id="tip" hidden></div>';
  $("metric").textContent=metrics[key][0]+" · µg/m³";
  $("metric").previousElementSibling.style.background=metrics[key][1];
}
$("chart").onpointermove=e=>{
  const rect=$("chart").getBoundingClientRect(), at=e.clientX-rect.left;
  const p=series[Math.max(0,Math.min(95,Math.round((at-35)*95/(rect.width-52))))];
  const t=$("tip");
  t.hidden=false;
  t.style.left=Math.max(0,Math.min(rect.width-165,at-60))+"px";
  t.textContent=time(p.t)+" · "+fmt(p[key])+" µg/m³ · "+p.alerts+" anomalie"+(p.alerts===1?"":"s");
};
$("chart").onpointerleave=()=>{$("tip").hidden=true};
window.addEventListener("resize",chart);
function choose(id){
  $("station").value=$("station").value===id?"":id;
  render();
}
function locations(){
  const places=data.latest.filter(p=>Number.isFinite(p.latitude)&&Number.isFinite(p.longitude));
  function pos(p,k){
    const a=places.map(r=>r[k]),min=Math.min(...a),max=Math.max(...a);
    return min===max?50:19+62*(p[k]-min)/(max-min);
  }
  $("list").replaceChildren();$("map").replaceChildren();
  $("map").hidden=!places.length;
  for(const p of data.latest){
    const name=p.sensor_id;
    const btn=document.createElement("button");
    btn.textContent=name;
    btn.classList.toggle("active",name===$("station").value);
    btn.onclick=()=>choose(name);
    if(places.includes(p)){
      const pin=btn.cloneNode(true);
      pin.onclick=btn.onclick;
      pin.style.left=pos(p,"longitude")+"%";
      pin.style.bottom=(pos(p,"latitude")-16)+"%";
      $("map").append(pin);
      const coords=document.createElement("small");
      coords.textContent=p.latitude.toFixed(4).replace(".",",")+"° · "+p.longitude.toFixed(4).replace(".",",")+"°";
      btn.append(coords);
    }
    $("list").append(btn);
  }
}
function render(){
  prediction?.abort();
  $("prediction").textContent="";
  const selected=$("station").value, matches=r=>!selected||r.sensor_id===selected;
  const rows=data.rows.filter(matches);
  latest=data.latest.filter(matches);
  const groups=Array.from({length:96},()=>[]),start=Date.parse(data.start);
  for(const row of rows)groups[Math.round((Date.parse(row.timestamp)-start)/(data.step*1000))]?.push(row);
  series=groups.map((g,i)=>({t:start+i*data.step*1000,alerts:sum(g,"alerts"),
    ...Object.fromEntries(Object.keys(metrics).map(k=>[k,mean(g,k)]))}));
  $("content").hidden=false;
  $("cards").replaceChildren();$("tabs").replaceChildren();
  for(const [k,[name,color]] of Object.entries(metrics)){
    for(const target of ["cards","tabs"]){
      const b=document.createElement("button");
      b.className=(target==="cards"?"card ":"")+(key===k?"active":"");
      b.setAttribute("aria-pressed",key===k);
      b.style.setProperty("--accent",color);
      b.innerHTML=target==="cards"?'<b>'+name+'</b><span>'+fmt(mean(rows,k))+'</span><small>Moy. · µg/m³</small>'+plot(series,k,true):name;
      b.onclick=()=>{key=k;render()};
      $(target).append(b);
    }
  }
  chart();locations();
  $("summary").innerHTML=rows.length?'<span><b>'+sum(rows,"count").toLocaleString("fr-FR")+'</b> mesure'+(sum(rows,"count")===1?"":"s")+'</span><span><b>'+sum(rows,"alerts")+'</b> anomalie'+(sum(rows,"alerts")===1?"":"s")+'</span><span><b>'+latest.length+'</b> station'+(latest.length===1?"":"s")+'</span>':"Aucune mesure sur cette période.";
  $("body").innerHTML=latest.map((p,i)=>'<tr><td>'+esc(p.sensor_id)+'</td><td>'+time(p.timestamp)+'</td>'+
    Object.keys(metrics).map(k=>'<td>'+fmt(p[k])+'</td>').join("")+'<td>'+fmt(p.temperature)+' °C</td><td>'+fmt(p.humidity)+' %</td><td>'+
    (p.alerts===1?'<em class="warn">Anomalie</em>':p.alerts===0?'<em>Normale</em>':'—')+'</td><td><button data-i="'+i+'">Prédire</button></td></tr>').join("");
  $("export").disabled=!latest.length;
}
$("body").onclick=async e=>{
  if(!e.target.matches("button"))return;
  prediction?.abort();prediction=new AbortController();
  const {count,alerts,...reading}=latest[e.target.dataset.i];
  $("prediction").textContent="Interrogation du modèle…";
  try{
    const res=await fetch("/classify",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(reading),signal:prediction.signal});
    const result=await res.json();
    $("prediction").textContent=res.ok?reading.sensor_id+" · "+(result.detected_anomaly?"Anomalie":"Mesure normale")+" · Probabilité d’anomalie : "+fmt(100*result.anomaly_probability)+" % · "+result.model_uri:res.status===422?"Mesure hors des limites acceptées par le modèle.":"Service de prédiction indisponible. Démarrez FastAPI sur le port 8000.";
  }catch(err){if(err.name!=="AbortError")$("prediction").textContent="Prédiction indisponible."}
};
$("export").onclick=()=>{
  const fields=["sensor_id","timestamp",...Object.keys(metrics),"temperature","humidity","alerts"];
  const csv=["Station;Horodatage (UTC);PM2,5;PM10;NO₂;O₃;Température;Humidité;Anomalie",...latest.map(row=>fields.map(k=>{
    let v=typeof row[k]==="number"?String(row[k]).replace(".",","):String(row[k]??"");
    if(k==="sensor_id"&&/^[\s=+@-]/.test(v))v="'"+v;
    return '"'+v.replaceAll('"','""')+'"';
   }).join(";"))].join("\r\n");
  const link=document.createElement("a");
  link.href=URL.createObjectURL(new Blob([csv],{type:"text/csv"}));
  link.download="dernieres-mesures.csv";link.click();setTimeout(()=>URL.revokeObjectURL(link.href),1000);
};
async function load(){
  pending?.abort();pending=new AbortController();
  const specific=$("range").value==="date";
  $("day").hidden=!specific;
  const query=specific?"day="+$("day").value:"hours="+$("range").value;
  try{
    const res=await fetch("/data?"+query,{signal:pending.signal});
    const d=await res.json();
    if(!res.ok)throw Error(res.status===422?"Vérifiez la date sélectionnée.":"Données indisponibles. Vérifiez la connexion à PostgreSQL.");
    data=d;
    const prev=$("station").value;
    $("station").replaceChildren(new Option("Toutes les stations",""),...data.latest.map(p=>new Option(p.sensor_id,p.sensor_id)));
    if(data.latest.some(p=>p.sensor_id===prev))$("station").value=prev;
    $("source").textContent=data.demo?"Données de démonstration":"PostgreSQL";
    $("status").textContent="Meknès, Maroc · Mise à jour à "+time(data.updated)+" UTC";
    $("error").hidden=true;
    render();
  }catch(err){
    if(err.name==="AbortError")return;
    $("content").hidden=true;$("error").hidden=false;$("error").textContent=err.message==="Vérifiez la date sélectionnée."?err.message:"Impossible de charger les mesures. Vérifiez la connexion et la base de données.";
    $("status").textContent="Mesures indisponibles";$("source").textContent="Hors ligne";
  }
}
$("station").onchange=render;
$("day").max=$("day").value=new Date().toISOString().slice(0,10);
$("day").onchange=$("range").onchange=$("refresh").onclick=load;
function nav(){document.querySelectorAll("nav a").forEach(a=>a.classList.toggle("active",a.hash===(location.hash||"#overview")))}
window.onhashchange=nav;nav();load();setInterval(load,30000);
