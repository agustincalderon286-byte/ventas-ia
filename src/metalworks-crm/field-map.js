import {createCoachPropertyService, normalizePropertyAddress, normalizePropertyCity} from '../coach-properties.js';
import {createTrafficRoutes, estimateItinerary} from '../coach-route-google.js';

const shop = '2059 Desplaines St, Blue Island, IL';
const minute = 60000;
const clock = t => new Intl.DateTimeFormat('es-US', {timeZone:'America/Chicago', hour:'numeric', minute:'2-digit'}).format(t);

// A street with a number and a locality is necessary for routing. Never use the
// approximate pins (ZIP or town centers) as driving destinations.
export function streetOf(lead) {
  const raw = String(lead?.addressLine || lead?.location || '').trim();
  const [line, second=''] = raw.split(',').map(s=>s.trim());
  const city = String(lead?.city || (/^(IL|Illinois)\b/i.test(second) ? '' : second)).trim();
  const zip = String(lead?.zipCode || raw.match(/\b60\d{3}\b/)?.[0] || '').trim();
  if (!/^\d+\s+.*[a-z]/i.test(line) || !city && !/^60\d{3}$/.test(zip)) return null;
  if (/\b(?!IL\b)[A-Z]{2}\s+\d{5}\b/.test(raw) && !/\bIL\s+\d{5}\b/i.test(raw)) return null;
  return {line,city,zip,query:[line,city,'IL',zip].filter(Boolean).join(', ')};
}

export async function parcelPoint(lead, properties) {
  const addr = streetOf(lead);
  if (!addr?.city) return null;
  const address = normalizePropertyAddress(addr.line);
  const city = normalizePropertyCity(addr.city);
  const result = await properties.search({address,city});
  if (result.truncated || result.missingCoordinates || result.candidates.length !== 1) return null;
  const p = result.candidates[0];
  if (normalizePropertyAddress(p.address)!==address || normalizePropertyCity(p.city)!==city ||
      (addr.zip && p.zipCode && addr.zip!==p.zipCode)) return null;
  return {lat:p.lat,lng:p.lon,source:'parcel',query:addr.query};
}

const day = new Intl.DateTimeFormat('es-US',{timeZone:'America/Chicago',month:'short',day:'numeric',year:'numeric'});
function tripClock(time, start) {
  return day.format(time)===day.format(start) ? clock(time) : day.format(time)+' · '+clock(time);
}

export async function travelPlan(routes, lead, previous, start=Date.now()) {
  const destination=streetOf(lead)?.query;
  const origin=previous ? streetOf(previous)?.query : shop;
  if (!destination || !origin) throw Error('Revisa las direcciones de salida y llegada.');
  const due = new Date(lead.nextActionAt || 0).getTime();
  const deadline = due - 10*minute;
  const plan = await estimateItinerary({start,deadline,origin,destination,
    fixed:!(deadline>start),minutes:routes.minutes});
  const scheduled=due>start;
  return {minutes:plan.first,leave:tripClock(plan.departure,start),arrival:tripClock(plan.arrival,start),
    scheduled,late:scheduled && plan.arrival>due,
    margin:scheduled ? Math.floor((due-plan.arrival)/minute) : null};
}

export function fieldTools({leads,eligible,visit,env=process.env,properties=createCoachPropertyService(),routes=createTrafficRoutes({
  mapsRoutesKey:env.CMWF_MAPS_ROUTES_KEY || env.COACH_MAPS_ROUTES_KEY,
  mapsFreeMonth:env.COACH_MAPS_FREE_MONTH,mapsFreeRequests:env.COACH_MAPS_FREE_REQUESTS,
})}) {
  // The same server-side deployment and the same atomic monthly ceiling as TEC.
  const windows = new Map();
  function allowed(user,kind) {
    const key=user+':'+kind;
    const now=Date.now();
    const slot=windows.get(key);
    if (!slot || slot.until<=now) windows.set(key,{until:now+60000,n:0});
    return ++windows.get(key).n <= (kind==='parcel'?32:8);
  }
  async function find(id) {
    if (!/^[a-f0-9]{24}$/i.test(String(id))) return null;
    const doc=await leads.findById(id).lean();
    return doc && eligible(doc) ? doc : null;
  }
  function register(app,requireAuth,actions) {
    const lookup = async(req,res)=>{
      res.set('Cache-Control','private, no-store');
      const auth=await requireAuth(req,res);
      if (!auth) return;
      const {kind,id,originId}=req.body || {};
      if (!req.is('application/json') || !['parcel','travel'].includes(kind) ||
        typeof id!=='string' || (originId!=null && typeof originId!=='string')) return res.sendStatus(400);
      if (!allowed(auth.email,kind)) return res.sendStatus(429);
      try {
        const lead=await find(id);
        if (!lead) return res.sendStatus(404);
        if (kind==='parcel') return res.json({point:await parcelPoint(lead,properties)});
        const previous=originId?await find(originId):null;
        if ((originId && (!previous || originId===id)) || !streetOf(lead)) return res.sendStatus(400);
        return res.json(await travelPlan(routes,lead,previous));
      } catch (err) {
        res.status(503).json({error:err.freeAllowance?'Sin cupo verificado este mes. Abre Google Maps.':
          'No se pudo confirmar la dirección o el trayecto.'});
      }
    };
    app.post('/api/metalworks-crm/job-map/lookup',lookup);
    actions?.post('/job-map/lookup',async(_, {kind,id,originId})=>{
      if (!['parcel','travel'].includes(kind) || typeof id!=='string' || (originId!=null && typeof originId!=='string'))
        actions.reject(400,'Indica el tipo y la ficha de destino.');
      const destination=streetOf(await find(id));
      const previous=originId ? streetOf(await find(originId)) : null;
      if (!destination || (originId && (!previous || originId===id || kind!=='travel')))
        actions.reject(409,'Verifica las direcciones de las fichas.');
      return { action: kind==='travel' ? 'Consultar trayecto con el proveedor de rutas' : 'Consultar la dirección en el servicio de propiedades',
        destination:destination.query, ...(kind==='travel' && { origin:previous?.query || 'Taller' }) };
    },lookup);
  }
  async function nextTrip(message,user,now) {
    if (!/\b(salir|salgo|trafico|manejo|trayecto|salida)\b/.test(message) ||
      !/\b(proxima|siguiente) (cita|visita|trabajo)\b/.test(message) ||
      /\b(cambia|borra|cancela|mueve|agenda|reprograma|edita)\b/.test(message)) return null;
    if (!allowed(user,'travel')) return 'Espera un minuto para volver a consultar tráfico.';
    try {
      const docs=await leads.find({nextActionAt:{$gt:now},status:{$nin:['lost','archived']}})
        .sort({nextActionAt:1}).limit(80).lean();
      const jobs=docs.filter(visit);
      if (!jobs.length) return 'No encontré una próxima visita presencial programada.';
      if (+jobs[0].nextActionAt===+jobs[1]?.nextActionAt) return 'Hay varias visitas a la misma hora. Elige una en el mapa del CRM.';
      const lead=jobs[0];
      if (!streetOf(lead)) return 'Falta verificar la dirección de la próxima visita.';
      const trip=await travelPlan(routes,lead,null,now.getTime());
      const date=new Intl.DateTimeFormat('es-US',{timeZone:'America/Chicago',weekday:'long',day:'numeric',month:'long'}).format(lead.nextActionAt);
      return 'La próxima visita del equipo es el '+date+' a las '+clock(lead.nextActionAt)+'. Desde el taller, Google Maps estima '+trip.minutes+' minutos con tráfico. '+
        (trip.late?'Saliendo ahora llegarías tarde.':'Salida sugerida a las '+trip.leave+'.');
    } catch { return 'No pude confirmar el tráfico. Verifica la ruta en Google Maps.'; }
  }
  return {register,nextTrip};
}
