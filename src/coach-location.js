// Ubicación actual del vendedor (piloto COACH_MARKETING_EMAILS). El teléfono la manda solo en el mensaje que la
// necesita («¿a qué hora salgo?», «búscame lugares cerca», «¿a quién visito por aquí?») y no se guarda en ningún lado.
// Se redondea a 3 decimales (unos 100 m): basta para calcular un trayecto en auto.
export function coachLocation(body) {
  const value = body?.coachLocation;
  if (!value || typeof value !== 'object') return '';
  const lat = Number(value.lat), lon = Number(value.lon), accuracy = Number(value.accuracy);
  if (!Number.isFinite(lat) || !Number.isFinite(lon) || Math.abs(lat) > 90 || Math.abs(lon) > 180 || (lat === 0 && lon === 0)) return '';
  // Una ubicación muy imprecisa (más de 3 km) daría tiempos falsos: mejor preguntar de dónde sale.
  if (Number.isFinite(accuracy) && accuracy > 3000) return '';
  return lat.toFixed(3) + ',' + lon.toFixed(3);
}

export const isCoordinates = value => /^-?\d{1,2}\.\d+,\s*-?\d{1,3}\.\d+$/.test(String(value || '').trim());

// «mi ubicación», «aquí», «donde estoy» o vacío: el vendedor no dijo un lugar de salida.
export const meansHere = value => /^(?:|mi ubicacion(?: actual)?|ubicacion actual|aqui|aca|donde estoy|desde aqui|desde donde estoy)$/
  .test(String(value || '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase().replace(/[.!¿?]/g, '').trim());

export const locationNote = 'El teléfono del vendedor compartió su ubicación actual solo para este mensaje. Si pide un trayecto, lugares o clientes ' +
  'cerca y no dice de dónde sale, usa «mi ubicación» como lugar de salida y deja vacío «cerca» al buscar lugares. Dile «desde donde estás»; ' +
  'nunca escribas coordenadas.';
