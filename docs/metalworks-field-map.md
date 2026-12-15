# Mapa de Chicago Metal Works

En el CRM, abre **Mapa**. Las citas de los próximos siete días aparecen de inicio. Elige **Clientes** para incluir personas sin cita. Esa vista toma los últimos 600 registros por actualización, excluyendo perdidos y archivados, y filtra la prospección comercial en frío. La búsqueda se aplica a la selección cargada.

## En el campo

- Pulsa **Cerca de mí** y acepta la ubicación. La posición se consulta una vez y se usa en el navegador. Para actualizarla, desactiva y vuelve a activar el botón. Las millas se calculan en línea recta.
- El símbolo ≈ y los bordes discontinuos indican que solo se conoce la zona. Un marcador como 3× reúne varios registros en un mismo punto. La distancia estimada de una zona puede dejar fuera del radio a un cliente cercano. Amplía el radio o busca por ciudad si falta alguien.
- **Verificar calles** compara hasta doce direcciones por tanda con el registro de Cook County. Solo se usa la parcela si hay una coincidencia única de calle y ciudad sin conflicto postal. La verificación dura hasta recargar o cambiar de intervalo. Si faltan datos, revisa **Por ubicar**.
- Selecciona al cliente y usa **Apple Maps** o **Google Maps** para navegar. **Tiempo con tráfico** permite elegir como origen el taller u otro cliente. Para citas futuras intenta dejar diez minutos de margen. El enlace de satélite abre Google Maps por separado.

## En la pantalla grande

Activa **Modo TV** para ampliar los números y la lista. **Todo Chicago** recupera la vista regional sin cambiar los filtros. **Pantalla completa** deja el mapa sin la lista. Las rutas de día siguen el orden de las citas y excluyen seguimientos telefónicos.

## Integración

La cartografía usa MapLibre GL y OpenFreeMap Liberty, con Leaflet como alternativa. La consulta manual de tráfico y la pregunta al asistente interno «¿A qué hora salgo para mi próxima visita?» usan Google Routes en el servidor. La pregunta busca la siguiente visita presencial del equipo desde el taller. No se generan avisos automáticos.

Se puede configurar CMWF_MAPS_ROUTES_KEY o reutilizar COACH_MAPS_ROUTES_KEY. Se aplica el contador mensual compartido de TEC y su configuración COACH_MAPS_FREE_MONTH y COACH_MAPS_FREE_REQUESTS. Si falta el cupo válido, el CRM ofrece abrir Google Maps. Una estimación puede consultar más de una hora de salida. Para comprobar el flujo sin consumir el cupo, ejecuta `node --test tests/metalworks-field-map.test.js`.
