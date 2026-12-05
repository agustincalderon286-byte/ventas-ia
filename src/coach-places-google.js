// Búsqueda de lugares con Google Maps (Places API, búsqueda por texto) para prospectar y poner exhibidor:
// «pulgas cerca de Blue Island», «iglesias en Cicero», «tiendas mexicanas en Aurora».
// Son datos públicos de negocios; no se manda nada del vendedor ni de sus clientes, solo lo que busca y dónde.
// Cada búsqueda cuenta contra su propio cupo gratis del mes (coach-route-allowance.js, sku «places-text-pro»).
import {createRouteAllowance} from './coach-route-allowance.js';
import {isCoordinates} from './coach-location.js';

// Solo campos del nivel «Pro» de Google (nombre, dirección y tipo): sin calificaciones ni horarios, que cuestan más.
const fieldMask = 'places.displayName,places.formattedAddress,places.primaryTypeDisplayName,places.businessStatus';
const clean = (value, max = 160) => String(value ?? '').replace(/[\p{Cc}\p{Cf}]+/gu, ' ').replace(/\s+/g, ' ').trim().slice(0, max);

// Botón «Cómo llegar» con el mismo formato que ya acepta el chat (https://www.google.com/maps/dir/?api=1…).
export function placeDirections(name, address) {
  const url = new URL('https://www.google.com/maps/dir/');
  url.search = new URLSearchParams({ api: '1', destination: [name, address].filter(Boolean).join(', '), travelmode: 'driving' });
  return url.href;
}

export function createPlaceSearch(config, { fetcher = fetch, now = Date.now,
  allowance = createRouteAllowance({ mapsFreeMonth: config.mapsFreeMonth, mapsFreeRequests: config.mapsPlacesFreeRequests || config.mapsFreeRequests },
    { now, sku: 'places-text-pro' }) } = {}) {
  const key = config.mapsRoutesKey;
  return {
    get enabled() { return Boolean(key) && allowance.configured(); },
    // here: «lat,lon» del teléfono cuando el vendedor no dijo dónde buscar; Google da preferencia a lo que está a unos 20 km.
    async search(query, near, here = '') {
      const text = clean(query, 120), place = clean(near, 120);
      if (!text) throw Object.assign(Error('Falta qué buscar.'), { invalid: true });
      if (!key || !await allowance.reserve()) throw Object.assign(Error('Cupo gratuito sin verificar o agotado.'), { freeAllowance: true });
      const res = await fetcher('https://places.googleapis.com/v1/places:searchText', {
        method: 'POST', redirect: 'error', signal: AbortSignal.timeout(10000),
        headers: { 'Content-Type': 'application/json', 'X-Goog-Api-Key': key, 'X-Goog-FieldMask': fieldMask },
        body: JSON.stringify({ textQuery: place ? text + ' en ' + place : text, languageCode: 'es', regionCode: 'US', pageSize: 8,
          ...(!place && isCoordinates(here) && { locationBias: { circle: { center: { latitude: Number(here.split(',')[0]), longitude: Number(here.split(',')[1]) }, radius: 20000 } } }) })
      });
      if (!res.ok) {
        const body = await res.json().catch(() => ({}));
        console.warn('[maps] Google no buscó lugares:', res.status, String(body?.error?.status || '').slice(0, 40));
        throw Error('Google Maps no pudo buscar lugares.');
      }
      const data = await res.json();
      return (Array.isArray(data.places) ? data.places : [])
        .filter(item => !item.businessStatus || item.businessStatus === 'OPERATIONAL')
        .map(item => ({ name: clean(item.displayName?.text, 100), address: clean(item.formattedAddress, 160), kind: clean(item.primaryTypeDisplayName?.text, 60) }))
        .filter(item => item.name && item.address).slice(0, 8);
    }
  };
}
