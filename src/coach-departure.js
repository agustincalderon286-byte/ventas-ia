// «Antes de salir» (plan Muse/TEC, bloque 3): lo que el vendedor necesita saber antes de ir a una cita de hoy.
// Junta la cita de la Agenda (la que llena el telemarketing) con su calendario y avisa de lo que cambió o no coincide.
// Solo compara datos ya leídos: no adivina nada. Respeta cómo trabaja el equipo: el vendedor no confirma citas ni le
// escribe al cliente; si algo no coincide, lo confirma su telemarketing.
const fold = value => String(value ?? '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase().replace(/[^a-z0-9ñ ]+/g, ' ').replace(/\s+/g, ' ').trim();
const words = value => fold(value).split(' ').filter(word => word.length > 2);
export const clockMinutes = clock => { const found = /(\d{1,2}):(\d{2})$/.exec(String(clock || '')); return found && Number(found[1]) < 24 && Number(found[2]) < 60 ? Number(found[1]) * 60 + Number(found[2]) : null; };
export const clockLabel = minutes => { const hour = Math.floor(minutes / 60), minute = minutes % 60; return (hour % 12 || 12) + ':' + String(minute).padStart(2, '0') + (hour < 12 ? ' a. m.' : ' p. m.'); };
// Una cita con alguno de estos resultados ya no está «por atender».
const closed = /cancel|reagend|no estaba|venta/;

// citas: las de hoy tal como las entrega leer_agenda_hoja. eventos: las citas de hoy de su calendario, o null si no se pudo leer.
export function departureBrief({ citas = [], eventos = null, cliente = '', nowMinutes = 0 } = {}) {
  const today = (Array.isArray(citas) ? citas : []).filter(cita => cita?.cliente);
  const byTime = (a, b) => (clockMinutes(a.hora) ?? 1e9) - (clockMinutes(b.hora) ?? 1e9);
  const wanted = words(cliente);
  const named = wanted.length ? today.filter(cita => wanted.some(word => fold(cita.cliente).includes(word))) : [];
  if (wanted.length && !named.length) return { cita: null, motivo: 'sin_coincidencia', citasDeHoy: today.sort(byTime).map(cita => ({ cliente: cita.cliente, hora: cita.hora })) };
  const open = cita => !closed.test(fold(cita.resultado));
  const pool = (wanted.length ? named : today.filter(open)).sort(byTime);
  if (!pool.length) return { cita: null, motivo: today.length ? 'todas_con_resultado' : 'sin_citas' };
  // La próxima: la primera que no pasó hace más de una hora; si todas pasaron, la última.
  const cita = pool.find(item => (clockMinutes(item.hora) ?? 1e9) >= nowMinutes - 60) || pool.at(-1);
  const at = clockMinutes(cita.hora), avisos = [];
  if (closed.test(fold(cita.resultado))) avisos.push('En la Agenda esta cita ya tiene resultado: «' + cita.resultado + '». Pregúntale a tu telemarketing antes de salir.');
  if (at === null) avisos.push('La cita no tiene hora en la Agenda. Pídele la hora a tu telemarketing.');
  else if (at < nowMinutes - 15) avisos.push('La hora de la cita ya pasó: era a las ' + clockLabel(at) + '.');
  if (/^sin direccion/.test(fold(cita.direccion))) avisos.push('La Agenda no tiene la dirección. Pídesela a tu telemarketing antes de salir.');
  if (/^sin telefono/.test(fold(cita.telefono))) avisos.push('La Agenda no tiene el teléfono del cliente.');
  if (Array.isArray(eventos)) {
    const name = words(cita.cliente);
    const hits = event => name.filter(word => fold(event.titulo).includes(word)).length;
    const mine = eventos.filter(event => name.length && hits(event) >= Math.min(2, name.length));
    if (!mine.length) avisos.push('Esta cita no está en tu calendario «Seguimientos TEC». Si quieres, te la preparo para que la confirmes con tu botón.');
    else {
      const times = mine.filter(event => !event.todoElDia).map(event => clockMinutes(event.inicio)).filter(value => value !== null);
      if (at !== null && times.length && !times.includes(at)) {
        avisos.push('No coincide la hora: en la Agenda es a las ' + clockLabel(at) + ' y en tu calendario a las ' + clockLabel(times[0]) + '. Que tu telemarketing te confirme cuál es la correcta.');
      }
      if (mine.some(event => event.invitacion === 'rechazada')) avisos.push('En tu calendario la invitación de esta cita aparece rechazada.');
    }
    if (at !== null) {
      const clash = eventos.filter(event => !mine.includes(event) && !event.todoElDia).map(event => ({ event, start: clockMinutes(event.inicio) }))
        .find(entry => entry.start !== null && Math.abs(entry.start - at) < 60);
      if (clash) avisos.push('A esa hora también tienes en tu calendario «' + String(clash.event.titulo).slice(0, 80) + '» a las ' + clockLabel(clash.start) + '.');
    }
  } else if (cita.enCalendario === 'no') {
    avisos.push('Esta cita no está en tu calendario «Seguimientos TEC». Si quieres, te la preparo para que la confirmes con tu botón.');
  }
  if (named.length > 1) avisos.push('Hoy hay ' + named.length + ' citas con ese nombre en la Agenda; esta es la de las ' + (at === null ? 'sin hora' : clockLabel(at)) + '.');
  const next = today.filter(item => item !== cita && open(item)).map(item => ({ item, start: clockMinutes(item.hora) }))
    .filter(entry => at !== null && entry.start !== null && entry.start > at && entry.start - at <= 120).sort((a, b) => a.start - b.start)[0];
  if (next) avisos.push('Después tienes otra cita a las ' + clockLabel(next.start) + ' con ' + next.item.cliente + '.');
  return { cita, avisos };
}
