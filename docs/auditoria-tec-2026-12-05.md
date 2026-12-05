# Auditoría de TEC Coach · 5 de diciembre de 2026

Pedido de Agustín: «audita la página completa y al Coach TEC». Revisión de solo lectura en cuatro partes (seguridad, cerebro del Coach, página y voz) más el registro del servidor de Render del 29-nov al 5-dic. No se cambió nada en producción durante la auditoría.

## Estado general

- **Servidor:** sin errores desde el 29-nov, salvo uno ya arreglado (llamada telefónica del 4-dic, `conversation_already_has_active_response`, publicado en d993570).
- **Pruebas:** 1,922 pruebas; con Node 24 (el del servidor) pasan todas. Con Node 20 fallan 4 por `Promise.withResolvers`, que es del ambiente, no del código.
- **Lo que está bien:** llamadas de Twilio con firma y verificación del número; conexiones de Google con PKCE y estado ligado a la sesión; sin redirecciones abiertas; la llave de OpenAI nunca llega al teléfono; el chat no permite inyectar HTML; los registros de la voz no guardan nombres, teléfonos ni conversaciones.

## Urgentes

| # | Qué pasa | Dónde | Arreglo |
|---|---|---|---|
| U1 | **Un dueño puede crear una subcuenta con el correo de un administrador y entrar a la Torre** (ve análisis, leads, teléfonos y direcciones de todos). El registro normal bloquea esos correos; crear subcuentas no. Verificado en el código. | `server.js` ruta `/api/coach/team/seats` (~29421) vs registro (~25635) | Rechazar en subcuentas los mismos correos que el registro (torre, prueba y pilotos). Mejor: dar permisos por cuenta, no por correo, y pedir llave de acceso (passkey) para la Torre. |
| U2 | **La hoja de Google se desconecta cada pocos días** («renovar permiso» el 29 y 30-nov, 1-dic y tres veces el 5-dic). Google invalida el permiso guardado (`invalid_grant`). Causa más probable: la app de Google está en *modo de prueba*, donde los permisos vencen a los 7 días. **Sin confirmar:** hay que verlo en Google Cloud Console. | `src/coach-sheets-connections.js:46` | Revisar el estado de publicación de la app «tec-coach-conexiones». Si está en prueba, pasarla a producción (afecta la verificación en curso). |
| U3 | **El Coach puede decir «Listo, ya lo anoté» sin haber anotado nada.** El filtro de «ya lo hice» falso no revisa cuando el Coach solo leyó datos, y no reconoce frases como «Te agendé a Ana», «Guardé la nota» o «Cita creada». | `src/coach-agent-seller.js:41, 300` | Ampliar el filtro y exigir la propuesta con botón cuando el vendedor pidió una acción. |
| U4 | **Las citas del telemarketing pueden caer en el día equivocado o desaparecer.** Escriben día/mes/año («5/12/26»), pero la Hoja TEC está en formato de Estados Unidos: «5/12/26» se guarda como 12 de mayo, y «15/12/26» queda como texto y la cita no aparece. | `src/coach-sheets-template.js:47, 131`, `src/coach-sheets-tools.js:93-97, 364` | Hoja en español de México (día/mes/año), validación de fecha en la columna A, aceptar años de 2 cifras y avisar de filas con fecha ilegible en vez de esconderlas. |
| U5 | **Por teléfono, la IA decide el «sí» de las confirmaciones.** El agente de la línea toma «sí» o un número como confirmación de enviar un correo, un WhatsApp o una cita; ahora ese texto lo escribe el modelo, no el vendedor. Además, los números que marcas no le llegan al agente tal cual. | `src/coach-call-realtime.js:119-128, 215-218`, `src/coach-wa-agent.js:63-80` | Pasar los números marcados directo al agente, sin el modelo, y no aceptar confirmaciones de envío dichas por la IA. |

## Importantes

| # | Qué pasa | Dónde |
|---|---|---|
| I1 | En «Tu día», **«No me sirve» en una cita esconde TODAS las citas por 7 días**, sin manera de deshacerlo. «Me sirve» no hace nada. | `public/coach/coach-muse.js:118, 167` |
| I2 | «Tu día» muestra **«Todo al día»** mientras carga y cuando falla la conexión; no reintenta aunque lo promete. | `coach-muse.js:220, 354, 359` |
| I3 | Los botones flotantes **RoyalOne y Audio tapan** botones de las tarjetas que no se pueden destapar. | `coach-muse.css:76-78` |
| I4 | Preguntas sobre **tus propias ventas** («¿Cuántas ollas vendí este mes?», «¿Cuánto enganche dio Pedro?», «Vale, ¿qué tengo mañana?») se van al Coach del catálogo, que no tiene tus datos. | `src/coach-agent-seller.js:139-147` |
| I5 | El Coach dice **«no está conectado»** cuando la conexión existe pero Google o la red fallaron un momento. | `src/coach-agent-tools.js:117, 175-178` |
| I6 | **Llamadas sin límite en el servidor:** el teléfono no tiene tope diario ni corte por silencio (un teléfono en el bolsillo sigue cobrando); los 15 minutos de la app y la web solo los cuida el teléfono; el contador diario se borra al publicar. | `src/coach-direct-voice.js:106-111`, `src/coach-call-realtime.js:204-206` |
| I7 | Por teléfono, el Coach puede decir **«te dejé la tarjeta en el chat»** aunque no hay pantalla: sus instrucciones se contradicen. | `src/coach-call-realtime.js:49` |
| I8 | **Saludo sin tu nombre** («[tu nombre]») en la app y la web: el saludo reemplaza las instrucciones del Coach en vez de sumarse. | `coach-direct-voice.js:258`, `CoachRealtimeCall.swift:94` |
| I9 | En la app, **una consulta sin respuesta deja la llamada en silencio**, y si la página se recarga a media consulta, la acción se puede hacer **dos veces**. | `CoachViewController.swift` (askPage), `CoachRealtimeCall.swift:462` |
| I10 | Una sesión de administrador «cambiada» a otra cuenta se reconoce por una cookie que el teléfono controla; debería usar lo que guarda el servidor. | `src/coach-connections.js:118`, `src/coach-direct-voice.js` |
| I11 | Consejos de venta para los pilotos del asistente gastan **dos llamadas de IA de más** antes de contestar, y una no se cobra al presupuesto. | `src/coach-connections.js:365-378` |
| I12 | Si se acaba el presupuesto mensual del asistente, **se apaga sin avisar** y el vendedor recibe respuestas sin sus datos. | `src/coach-agent-seller.js:192` |

## Menores y limpieza

- **Textos:** todavía dice «Jorge» en el aviso de la demo, en el resumen de la visita, en el tutorial y en una etiqueta para lectores de pantalla; el saludo del chat dice «Coach de Cierre». Unas 44 líneas sin acentos («Cerrar sesion», «Suscripcion», «Aqui… donde… que»). El tutorial dice 90 segundos para notas de voz; el límite real es 3 minutos.
- **Guía de bienvenida** habla de la barra de arriba y de «Empieza por Cierre», que ya no aplican al piloto, y sale encimada con el aviso de analítica.
- **«Instalar TEC»** aparece dentro de la app de iPhone.
- **Zoom al tocar campos** en iPhone (174 campos con letra menor a 16 px), incluido el selector de voz a media llamada.
- **Al abrir la app:** unas 11 consultas de Marketing que no se ven, Mi día y el CRM se piden dos veces, y el service worker vuelve a descargar ~45 archivos cada vez.
- **Botones chicos** (menos de 44 px): «Me sirve/No me sirve», RoyalOne, Audio, Colgar y el selector de voz.
- **Voz:** recorte de interrupciones mal medido cuando hay audio en cola; la cola de respuestas puede perder la despedida de los 30 minutos; otras funciones de audio de la app no revisan si hay llamada; sesiones de red que no se cierran en la app.
- **Cerebro:** el límite de tiempo descarta trabajo terminado; el reintento puede duplicar mensajes de texto; un mensaje que termina en un número largo (teléfono o número de orden) se salta al asistente; el límite diario se reinicia a la medianoche del servidor (probablemente 6 pm de Chicago); encabezados renombrados en la Agenda parecen pestaña faltante.
- **Seguridad menor:** el CSP real está solo en modo de reporte; CORS acepta localhost en producción; el registro crea la cuenta antes del pago; los avisos técnicos podrían guardar números si alguien los manda.

## Simplificación («pocos botones»)

- Quitar «Me sirve / No me sirve» de las tarjetas (hoy son 14 botones en la primera pantalla).
- Esconder a los vendedores el selector de voz con nombres en inglés (es para tus pruebas) y dejar un solo botón de colgar.
- Quitar de «Más»: «Inicio» (sale de la app), «Chef» (se ve para todos), «Instalar TEC» dentro de la app y juntar «Guía de bienvenida» con «Tutorial y ayuda».
- Mostrar RoyalOne y Audio solo en Cierre o durante la demo.

## Paquetes propuestos

1. **Seguridad y datos correctos:** U1, U3, U4, U5, I4, I5, I10, I12.
2. **Tu día y pantalla:** I1, I2, I3, textos con Jorge, acentos, guía, «Instalar», zoom y simplificación.
3. **Voz:** I6, I7, I8, I9, más los menores de voz.
4. **Rendimiento:** consultas repetidas al abrir y service worker.
5. **Google:** U2, requiere revisar la consola de Google (la sesión de Chrome de Agustín).
