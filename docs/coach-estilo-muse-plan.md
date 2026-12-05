# Plan: TEC Coach al estilo Muse

Fecha: 4 de diciembre de 2026. Pedido de Agustín después de probar la llamada en vivo y la app Muse de Meta.

Lo que pidió:

- Que el Coach **muestre lo que está haciendo**, para no quedarse callado y que el vendedor piense «¿me escuchas?».
- Que lo que el Coach quiere que hagas **aparezca en la misma pantalla del chat**, como las tarjetas de conexión de Muse, en lugar de mandarte a buscar un botón en otra pestaña.
- Un **feed** con tarjetas que se arman solas con lo que pasa en tu trabajo, cada una con un botón para resolverla.
- Un **muñequito** arriba.
- Pocos botones; casi todo se hace hablando con la IA.

Todo se construye en orden y **se publica junto al final**, primero solo para la cuenta de Agustín. Nada se copia de Meta: el diseño, el personaje y los textos son propios de TEC.

---

## Paso 1 · El Coach muestra lo que está haciendo

Es la base de todo lo demás.

**En la llamada en vivo**

- Estados claros y siempre visibles: *Te escucho* (con ondas que se mueven con tu voz), *Pensando*, *Hablando* y *Revisando en TEC*, que dice qué revisa: «Revisando tu calendario», «Buscando en tu hoja».
- Si terminaste de hablar y la respuesta tarda más de un segundo, aparece «Te escuché, estoy pensando». Así nunca hay silencio sin explicación.
- La voz ya dice «déjame revisar» antes de consultar datos; se mantiene.

**En el chat escrito o con audio**

- Hoy solo dice «Pensando…». Va a mostrar cada paso del Coach mientras trabaja: «Leyendo tu hoja del 4 en 14», «Buscando tus citas de mañana», «Preparando la cita».
- Técnico: `runAgentLoop` (src/coach-agent-loop.js) recibe un aviso por cada herramienta que pide el modelo, y `/chat` lo manda como evento `status` que la app ya sabe mostrar. Cada herramienta tiene una frase en español; nunca se muestran datos personales en esos avisos.

## Paso 2 · El muñequito de TEC

- Un personaje propio de TEC, dibujado para nosotros (no el de Meta). Antes de construirlo te muestro **3 propuestas de diseño** y eliges una.
- Vive arriba del Coach y **cambia según lo que hace**: tranquilo cuando espera, atento cuando te escucha, pensando, hablando y trabajando (por ejemplo, revisando unos papeles mientras busca en tu hoja).
- En la llamada en vivo aparece grande en el centro y se mueve al ritmo de la voz.
- Se presenta como «tu Coach de TEC», igual que la voz.
- Técnico: dibujo vectorial con animación ligera (SVG y CSS), sin videos, para que cargue rápido y no gaste batería. Respeta la opción de «reducir movimiento» del teléfono.

## Paso 3 · Tarjetas dentro del chat

Lo que el Coach quiere que hagas aparece como una tarjeta con **un solo botón**, en la misma pantalla.

**Tarjetas de conexión (las primeras)**

- Cuando le pides algo que necesita Gmail, Calendar, tu hoja de Google o Contactos y no está conectado, el Coach pone la tarjeta con el ícono del servicio, una frase sencilla de para qué sirve y el botón **Conectar**.
- Tocas, eliges tu cuenta de Google y **regresas al mismo chat**. La tarjeta cambia a **Conectado** y el Coach termina solo lo que le habías pedido, sin que lo repitas.
- Si una conexión vence o Google pide permiso otra vez, aparece la tarjeta **Volver a conectar**.
- Técnico: hoy esos botones viven en `/mis-conexiones/` y exigen abrirse desde ese panel. Se agrega una entrada desde el chat que valida la misma sesión, guarda la pregunta pendiente y regresa a `/coach/app/` con el resultado. `Mis conexiones` sigue existiendo para quien la use.

**El resto de tarjetas, con el mismo diseño**

- Las que ya existen se pasan al mismo estilo y muestran su estado: *pendiente*, *hecho* o *cancelado*. Son confirmar cita, elegir horario, confirmar correo, llamar, mensaje de texto e ir a una pestaña.
- Nuevas:
  - **Datos que faltan de la demo:** las preguntas de la visita en una tarjeta que se contesta con voz o con un toque.
  - **Royal One:** abre el pedido con los datos de la venta a la vista.
  - **Referido guardado:** muestra lo que se anotó en la hoja, con «Corregir».
- **Durante la llamada en vivo:** si el Coach deja una tarjeta, la voz lo dice («te dejé la tarjeta para confirmar») y la tarjeta aparece en pantalla mientras sigues hablando.

## Paso 4 · Feed «Tu día»

Tarjetas que se arman solas con lo que ya sabe TEC. Solo cosas del trabajo real del vendedor: nada de confirmar citas ni de mandar WhatsApp a clientes.

| Tarjeta | De dónde sale | Botón |
|---|---|---|
| Tus citas de hoy y mañana, con dirección y notas del telemarketing | Calendario TEC y la hoja de agenda | «Ver cómo llegar» y «Prepárame la demo» |
| Demo con datos pendientes | Visitas grabadas con preguntas abiertas | «Completar» |
| Referidos del 4 en 14 sin pasar al telemarketing | Hoja 4 en 14 | «Revisarlos con el Coach» |
| Cómo vas con tu meta de leads de la semana | Mi día | «Plan para hoy» |
| Tu exhibidor de hoy, o el aviso si no hay ninguno | Mi día | «Abrir ruta» |
| Venta sin llenar en Royal One | Resultado de la demo | «Llenar Royal One» |
| Conexión vencida o que falta | Mis conexiones | «Conectar» |

- Cada tarjeta: título, una frase de resumen, a veces un recuadro con los datos clave (hora, dirección, cuántos referidos) y **un botón que abre al Coach con ese tema listo**.
- **Me sirve / No me sirve** en cada tarjeta: con «no me sirve» ese tipo de tarjeta baja o deja de salir para ese vendedor.
- **Orden:** primero lo urgente (la cita de hoy), luego lo pendiente y al final el avance.
- Los avisos de 8 am, 1 pm y 9 pm abren el feed.
- Técnico: las tarjetas se arman con reglas sobre los datos que ya tenemos. Es rápido, gratis y no inventa nada. La IA solo entra al tocar el botón. Se usa la misma lectura de Mi día (`src/coach-my-day.js`), las visitas pendientes, la hoja 4 en 14 y el calendario TEC.

## Paso 5 · Pantalla más sencilla (decisión de Agustín)

Hoy la app tiene más de 12 pestañas. Propuesta, solo para el piloto:

- Barra de abajo con 4 botones: **Coach** (chat y llamada), **Tu día** (feed), **Cierre** y **Más** (el resto de pestañas, sin quitar ninguna).
- Al abrir la app se ve **Tu día**, con el muñequito arriba y el botón de llamada a la mano.

## Paso 6 · Pruebas y publicación

1. Pruebas automáticas de cada pieza. Hoy hay 1,901 y deben seguir pasando todas.
2. Simulación en el navegador con datos ficticios (555-01xx, example.invalid): llamada, tarjetas, conexión de ida y vuelta, feed y tamaño de iPhone.
3. Revisión en tu iPhone antes de publicar.
4. **Se publica todo junto con tu orden**, activado solo para tu cuenta (`COACH_MUSE_STYLE_EMAILS`). Cuando lo apruebes, se abre a Rigoberto y al resto del piloto.

## Decisiones de Agustín (4-dic-2026)

1. **Muñequito:** 3 propuestas propias para elegir; se presenta como «tu Coach de TEC», sin nombre propio.
2. **Feed «Tu día»:** es la primera pantalla al abrir la app.
3. **Pantalla sencilla (Paso 5):** entra en este paquete.
4. **Piloto:** solo su cuenta primero.

Fuera de este plan queda pasar **el número de teléfono de Jorge** a la voz directa. Se puede hacer después, por separado.
