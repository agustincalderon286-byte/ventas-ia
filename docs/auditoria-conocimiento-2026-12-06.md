# Lo que sabe el Coach del negocio · auditoría del 6-dic-2026

Revisión de solo lectura: no se cambió ningún archivo de datos ni de código. Garantías, devoluciones y pagos se compararon con las páginas oficiales en vivo de royalprestige.com (es-us) el 6-dic-2026.

## Cómo le llega el conocimiento a cada parte

- **Chat del Coach, WhatsApp, teléfono y llamada de voz:** leen la misma biblioteca de 9 fuentes (`src/knowledge/coach-knowledge.js:8-18`). Son productos, catálogo Innove, garantía, cuidados, recetas, DocuCite, `lista_de_precios.json`, devoluciones y códigos internos (solo código y nombre). Ningún material de entrenamiento de ventas entra ahí.
- **Voz:** no lleva datos propios. Para un dato concreto pregunta al chat con `consultar_coach`.
- **Chef antiguo «Agustin 2.0» (público):** `construirContextoEstaticoChef`, en `server.js:24355`. Sigue activo por `POST /chat` (`public/app.js`, `public/index.html`) y por los webhooks de SMS y del WhatsApp de prueba de Twilio (`server.js:34098`, `34176`). Es el único que usa el material viejo.
- **Búsqueda vectorial:** importa todo `src/data` sin filtro. Está apagada porque `ENABLE_VECTOR_SEARCH` no existe en Render (lo revisé el 6-dic).

## Urgente

### U1. Datos reales de clientes llegan al chef público

`Eric_Material_viejo` es una bitácora de telemarketing de Chicago de 2020–2021. Tiene 834 registros con nombre, cónyuge, teléfono, ciudad y código postal, y notas que mencionan salud, separaciones y deudas.

- **Cuándo se usa:** el chef público agrega los 3 primeros registros completos al prompt cuando el mensaje dice «venta» o «cerrar», o cuando `detectarInteresComercial` lo detecta (`server.js:24444-24454`).
- **Riesgo:** esos datos se mandan a OpenAI y el modelo podría repetírselos a un visitante.
- **Además:** el archivo está guardado en git.

### U2. Datos inmobiliarios ajenos en el mismo chef

`redfin_23` (198 KB) son casas de Cicero copiadas de Redfin/MLS.

- **Cuándo se usa:** entra completo al prompt si el mensaje contiene «inversion», «renta» u otras palabras parecidas (`server.js:24479-24483`).
- **El problema:** la búsqueda no exige que sea la palabra completa, así que «cuarenta» también la activa porque contiene «renta».

### U3. Falta el derecho de cancelación de 3 días

En ventas en casa de $25 o más, el cliente tiene 3 días hábiles para cancelar y hay que darle el aviso por escrito (regla de la FTC).

- **Lo que falta:** ninguna fuente ni ningún prompt lo menciona.
- **Lo que pasa hoy:** `classifyCoachQuestion` (`coach-knowledge.js:146`) manda las preguntas de «cancelar pedido» a la política de devolución de 10 días con producto sin abrir. Eso no es lo mismo que la cancelación legal.

### U4. Devolución prometida que no existe

`12_cierres_alex_dey.json:212-216` enseña a escribir en el contrato «100% de su dinero» en 30 días, o en 15 si el cónyuge no está de acuerdo.

- **La política real** (`tec_returns_us.json`): 10 días, solo con el producto sin abrir (20 días en Nueva York).
- **Dónde se usa:** hoy solo en el chef antiguo.

## Precios

1. **El Coach cotiza con `lista_de_precios.json`.** Tiene 181 filas y 153 códigos, pero **no tiene fecha**, así que no se sabe si es la de 2026.
2. **Cuatro códigos hacen que el Coach se niegue a dar precio.** Están repetidos con nombres distintos y el Coach contesta «conflicto en catálogo»:
   - CO9605, tapa mediana
   - CO9610, tapa grande
   - CO9630: aparece como «Sartén 8" Innove» y como «Sartén Gourmet 8"»; según la lista interna, el Innove es CO9230.
   - WF0654: aparece como «3 cartuchos FP Ultra» y como «Luz ultravioleta».
3. **Códigos mal escritos:**
   - CU814 debería ser CU0814.
   - «PR0333 » tiene un espacio al final.
   - Hay una fila sin código: «Accesorios de cosina Precision Series 3», $499.
4. **Precios dudosos:**
   - PR2124 «Juego de 4 cacerolas» $1,299: en la lista interna es otra cosa y la diferencia es 30 veces lo normal.
   - RP0140 «3 cartuchos» $79: la diferencia es 33 veces.
5. **Productos sin precio:**
   - Elite
   - Smart Temp
   - BaristArt (CO2206)
   - Cubiertos American
   - Copas de helado SP0252
   - Milk & Butter Warmers
   - Unidad de Combinación
   - La olla de presión nueva CO1458
   - En la página oficial, el extractor y el FrescaPure usan códigos nuevos (JU0026, WF0499) que no están en ninguna lista.
6. **Faltas de ortografía que un vendedor podría repetir:** «COSINA», «UTELSILIOS», «PERFETC POP», «EXTRACTOR DE JUEGO»…
7. **Producto de prueba cargado como real:** «Test site sync», código 12345, en `royalprestige_productos_site.json`.
8. **Costos de distribuidor (`Lista_Precios_2026`):** tienen recargo arancelario y salen como en promedio una sexta parte del precio al público. El Coach no los lee y no salen a la web, pero el archivo está en el repositorio.

## Garantías, devoluciones y pagos

- **La garantía coincide al 100% con la página oficial (versión No. 28).** Por ejemplo:
  - Ollas: 50 años.
  - Power Blender Max: 7 años.
  - FrescaPure: 15 años.
  - FrescaFlow: 5 años, y se anula con agua de pozo.
  - Easy Release: 5 años.
  - El prompt prohíbe decir «50 años» para todo.
- **Devoluciones coinciden con la página oficial:** 10 días sin abrir y 60 días para intercambio.
- **Pagos (`royalprestige_pagos_site.json`) coinciden con la página oficial:**
  - Western Union «HYCITE»
  - MoneyGram $6.95
  - Cargo de $10 por pago por teléfono, que se perdona con pago automático
  - customers.hycite.com
  - **Pero ninguna parte del Coach usa este archivo.**
- **Mensualidad:** el Coach estima «mensualidad = 5% del total» y «+10% de impuesto +5% de envío» (`coach-knowledge.js:62`, `server.js:25029`). Ninguna fuente oficial lo respalda, y el impuesto cambia según el estado. Si el vendedor da una mensualidad concreta sin tasa ni plazo, puede tener problemas con las leyes de crédito.
- **Exclusiones de garantía que conviene que el Coach diga:**
  - Cubre solo productos pagados en su totalidad y cuentas al corriente.
  - Solo pasa a familiares directos.
  - El cliente paga el envío del reclamo.

## Plan de negocio y entrenamiento de ventas

- **`plan_negocio_2026_us_coach.json`:**
  - Enseña los niveles Blue, Royal y Premier, la vía rápida de Director Junior a Distribuidor y los bonos.
  - No dice cuánto gana el vendedor por venta.
  - Las iniciativas 4 y 5 ya vencieron (30-jun-2026 y 30-mar-2026) y se siguen enseñando.
- **Promesas de ingresos (riesgo con la FTC):**
  - `mentalidad_ventas_olmedo.json:175` dice «$8,000+/mes en ingresos».
  - `reclutamiento_ciprian.json` dice «van a ganar mucho dinero».
- **`Demo_venta_1` es una demo de Ecuador**, con precios, cuotas y «cédula» de allá. Además:
  - Las cuentas no cuadran.
  - Hace afirmaciones de salud sin respaldo: «teflón similar al benceno», «80% de enfermedades».
  - Menciona clientes reales.
- **Contradicciones con cómo trabaja el equipo:**
  - `sistema_4_citas_14_dias` pone al vendedor a hacer citas en vivo.
  - Abre con «no les estoy vendiendo nada».
  - Descarta solteros.
- **Archivos que se cargan pero ninguna parte usa:** el plan de negocio, 4 citas en 14 días, el manual del novato 2016, Mentalidad y pagos. El Coach responde objeciones y cierres sin esos datos.
- **Calendario de clases (`royalprestige_clases_site.json`):** las fechas son de 2023.

## Qué se puede arreglar

1. **Hoy:** sacar `Eric_Material_viejo`, `redfin_23`, `Demo_venta_1` y el bloque de ventas del chef público. Quitar los datos de clientes del repositorio.
2. Agregar la cancelación de 3 días al Coach y corregir el cierre de «30 días / 100%».
3. Limpiar la lista de precios: los 4 códigos repetidos, los códigos mal escritos, la ortografía y el producto de prueba. Ponerle fecha. Agregar los productos sin precio cuando Agustín tenga la lista 2026.
4. Conectar los métodos de pago oficiales al Coach. Cambiar «mensualidad 5%» por «pregunta los planes vigentes en Royal One».
5. Darle al Coach una guía de ventas curada: 4 citas, plan de negocio vigente, cierres revisados y sin promesas de ingresos.

## Arreglado el mismo 6-dic-2026 (Agustín: «arregla todo»; la mensualidad del 5% se queda porque así la enseña él)

- **Chef público:** ya no carga la bitácora de clientes, Redfin ni la demo de Ecuador, y no recibe bloques de ventas, cierres, reclutamiento ni bienes raíces. Los tres archivos se quitaron del repositorio, pero siguen en el historial de git.
- **Búsqueda vectorial:** nunca indexa `Lista_Precios_2026`, la lista de costos.
- **Cancelación:** fuente nueva `tec_cancelacion_us.json` con la regla federal de 3 días hábiles. El Coach la usa cuando preguntan por cancelar una compra o una devolución; «cancelar la cita» no la activa.
- **Pagos:** las formas oficiales de pago (`royalprestige_pagos_site.json`) ya llegan al Coach.
- **Garantía:** el prompt dice las condiciones de la garantía cuando preguntan si algo está cubierto.
- **Guía de ventas** (`src/coach-sales-guide.js`): cuando la pregunta es de ventas, el Coach de los vendedores recibe hasta dos guías: cierres, plan de negocio, reclutamiento, 4 citas, mentalidad o manual del novato. Van con reglas que mandan sobre la guía: no prometer ingresos, plazos reales de devolución y cancelación, el telemarketing llama, los pedidos en Royal One y no ofrecer iniciativas vencidas.
- **Material de ventas corregido:**
  - Cierres: sin «100% de su dinero» y sin cheques posfechados.
  - Mentalidad y reclutamiento: sin cifras de ingresos.
  - Plan de negocio: las iniciativas 4 y 5 quedan marcadas como vencidas.
  - 4 citas: ya no dice «no les estoy vendiendo nada».
- **Lista de precios:**
  - Tapas CO9605 y CO9610 con un solo nombre.
  - Sartén 8" Innove pasa a CO9230.
  - Luz ultravioleta pasa a WF0653.
  - CU814 pasa a CU0814 y SP1867 a SP1857.
  - Se quitó el espacio en PR0333 y se corrigió la ortografía.
  - Los cartuchos ahora dicen que son cartuchos.
  - Se borró el producto de prueba.
  - Las fotos y los videos siguen ligados a los códigos nuevos.
- **Pruebas:** `tests/coach-knowledge-audit.test.js`. Pasan las 2,007 pruebas en Node 24.

## Lo que falta y necesita a Agustín

- La lista de precios 2026 al público, para ponerle fecha y agregar Elite, Smart Temp, la olla de presión nueva CO1458, el extractor JU0026, el FrescaPure WF0499 y los demás que no tienen precio.
- Confirmar el precio de la luz ultravioleta WF0653: se dejó en $319, igual que en la lista.
- Confirmar «Juego de 4 cacerolas» PR2124 a $1,299: en la lista interna ese código es una sola cacerola.
- Decidir si se limpia el historial de git (los datos de clientes siguen en commits viejos). Para eso hay que reescribir el historial.
