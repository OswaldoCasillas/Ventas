# NiceCream · Caja v2

Caja móvil (GitHub Pages, carpeta docs) y movimientos de inventario para General y Mercado.

## Puesta en marcha (sin afectar datos históricos)

1. Revisar los PR de Ventas y ventas-backend. No operar mientras se despliega.
2. En Vercel, proyecto ventas-backend: definir `POS_API_KEY` con una clave privada de mínimo 12 caracteres (preferible aleatoria y larga). Conservar GH_TOKEN; debe crear issues con el usuario OswaldoCasillas. Si usa otra cuenta, configurar POS_ISSUE_AUTHOR de Vercel y la variable del repositorio Ventas con el mismo login. No guardar claves en Git.
3. Integrar primero Ventas y luego ventas-backend; comprobar que Vercel despliega el código nuevo y que GitHub Actions y Pages están activos. En esta ventana la caja antigua no debe usarse. GitHub Pages debe publicar desde main/docs.
4. Abrir la caja en Safari iPhone, pulsar Acceso y usar la clave. Puede añadirse a la pantalla de inicio. Verificar con un movimiento real controlado y, si procede, revertirlo desde una corrección/cancelación.
5. No reactivar ni reprocesar issues antiguos automáticamente. Revisar los pendientes históricos y hacer conciliación de inventarios antes de volver a operar. No deduplicar solo por importe/fecha.

## Garantías y límites

- Cada movimiento tiene un UUID estable, guardado localmente antes de enviar. Reintentos usan el mismo ID; no se confirma hasta que el ledger se publica en el commit que incluye el inventario. Una solicitud HTTP correcta no equivale a una venta confirmada.
- El trabajador recorre issues v2 abiertos, de la cuenta designada. Ante un push concurrente vuelve a calcular desde el último main, nunca rebasa CSV de movimientos. Una ejecución periódica recupera solicitudes aún abiertas. Se valida el movimiento completo en una copia antes de aplicar.
- La caja distingue venta, merma, producción, traslado, ajuste, corrección y cancelación. Los precios cero explícitos se respetan. Stock insuficiente rechaza el movimiento. Correcciones identifican por número de issue, no por txn_id histórico.
- La cola es local al dispositivo; el ledger es común. No se promete sincronización instantánea: GitHub Actions y Pages pueden demorarse. Si se borra el almacenamiento del iPhone, se pierde el historial local, pero no los movimientos confirmados.
- La API antigua permitía solicitudes sin clave; la nueva requiere clave de servidor. El repositorio público sigue exponiendo los datos publicados; valorar hacerlo privado y migrar la publicación si contienen información sensible.
- No se eliminan ventas históricas automáticamente. Se detectaron identificadores source_id repetidos y 16 txn_id compartidos por más de un issue; requieren conciliación humana.
- Las notificaciones Slack del procesador anterior no se han migrado en esta versión. El workflow de seed de Mercado es una operación manual independiente; no ejecutarlo durante el procesamiento.
- El backend y frontend deben desplegarse juntos. No usar en producción antes de completar la prueba de integración.

## Pruebas
`python -m unittest discover -s tests -v`
