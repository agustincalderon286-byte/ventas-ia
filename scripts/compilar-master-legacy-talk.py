# Arma src/data/master_legacy_talk.json (lo que usa el Coach) desde las lecciones revisadas de Master Legacy Talk.
# Uso: python3 scripts/compilar-master-legacy-talk.py /Volumes/Modelos_IA/Codex/2026-12-06/TEC-master-legacy-talk
# Lee lecciones/*.json y, si existen, personas-consolidado.json (perfiles finales) y nombres-canonicos.json
# ({"variante": "Nombre canónico"}) para que cada lección quede con el mismo nombre del líder.
import json, sys, unicodedata, re
from pathlib import Path
from datetime import date

src = Path(sys.argv[1])
out = Path(__file__).resolve().parent.parent / 'src' / 'data' / 'master_legacy_talk.json'
canon = json.loads((src / 'nombres-canonicos.json').read_text(encoding='utf8')) if (src / 'nombres-canonicos.json').exists() else {}
norm = lambda t: re.sub(r'\s+', ' ', unicodedata.normalize('NFD', str(t)).encode('ascii', 'ignore').decode().lower()).strip()
canon_n = {norm(k): v for k, v in canon.items()}
# Si el nombre canónico es null (presentador sin identificar), se queda como viene.
nombre = lambda n: canon_n.get(norm(n)) or str(n or '').strip()

# excluir.json: {"charlas": [ids repetidas], "lecciones": [{"id": "<videoId>-<n>", "motivo": "…"}]} (revisión de seguridad).
excluir = json.loads((src / 'excluir.json').read_text(encoding='utf8')) if (src / 'excluir.json').exists() else {}
charlas_fuera = set(excluir.get('charlas', []))
lecciones_fuera = {item['id'] if isinstance(item, dict) else item for item in excluir.get('lecciones', [])}
lecciones, frases, historias, plan, personas = [], [], [], [], {}
charlas = 0
for f in sorted((src / 'lecciones').glob('*.json')):
    d = json.loads(f.read_text(encoding='utf8'))
    if d['id'] in charlas_fuera: continue
    charlas += 1
    video = d['video']
    charla = d['titulo']
    def enlace(s): return f'{video}&t={int(s)}s' if s else video
    for p in d.get('ponentes', []):
        key = nombre(p.get('nombre', ''))
        if not key: continue
        entry = personas.setdefault(key, {'nombre': key, 'alias': [], 'nivel': '', 'ciudad_pais': '', 'linea': '', 'perfil': '', 'charlas': []})
        for campo in ('nivel', 'ciudad_pais', 'linea', 'perfil'):
            if len(str(p.get(campo, ''))) > len(entry[campo]): entry[campo] = str(p[campo]).strip()
        if p.get('nombre') and p['nombre'] != key and p['nombre'] not in entry['alias']: entry['alias'].append(p['nombre'])
        entry['charlas'].append({'titulo': charla, 'video': video, 'fecha': d['fecha'], 'nota': d.get('nota')})
    for i, l in enumerate(d.get('lecciones', [])):
        if f"{d['id']}-{i + 1}" in lecciones_fuera: continue
        lecciones.append({'id': f"{d['id']}-{i + 1}", 'tema': l['tema'], 'titulo': l['titulo'].strip(), 'que_hacer': l['que_hacer'].strip(),
                          'frase_exacta': str(l.get('frase_exacta') or '').strip(), 'autor': nombre(l.get('autor', '')),
                          'enlace': enlace(l.get('segundos')), 'video': video, 'charla': charla, 'fecha': d['fecha'],
                          'nota_charla': d.get('nota'), 'aplica_eeuu': bool(l.get('aplica_eeuu', True)), 'ojo': str(l.get('ojo') or '').strip()})
    for fr in d.get('frases', []):
        frases.append({'texto': fr['texto'], 'autor': nombre(fr.get('autor', '')), 'enlace': enlace(fr.get('segundos')), 'charla': charla})
    for h in d.get('historias', []):
        historias.append({'autor': nombre(h.get('autor', '')), 'historia': h['historia'], 'enlace': enlace(h.get('segundos')), 'charla': charla})
    for p in d.get('plan_negocio', []):
        plan.append({'dato': p['dato'], 'anio': p.get('anio', ''), 'charla': charla, 'video': video, 'nota': 'confirmar con el plan vigente'})

# Perfiles finales escritos con todas las charlas de cada persona, si ya existen.
if (src / 'personas-consolidado.json').exists():
    for p in json.loads((src / 'personas-consolidado.json').read_text(encoding='utf8')):
        key = nombre(p['nombre'])
        entry = personas.setdefault(key, {'nombre': key, 'alias': [], 'charlas': []})
        entry.update({k: v for k, v in p.items() if k in ('nivel', 'ciudad_pais', 'linea', 'perfil', 'alias') and v})

doc = {'metadata': {'fuente': 'Master Legacy Talk (YouTube @masterlegacytalk8624): charlas de líderes de Royal Prestige',
                    'generado': date.today().isoformat(), 'charlas': charlas, 'lecciones': len(lecciones), 'personas': len(personas),
                    'nota': 'Experiencias de líderes, no reglas oficiales. Cifras de ingresos = historia del líder, nunca promesa.'},
       'personas': sorted(personas.values(), key=lambda p: -len(p['charlas'])),
       'lecciones': lecciones, 'frases': frases, 'historias': historias, 'plan_negocio': plan}
out.write_text(json.dumps(doc, ensure_ascii=False, indent=1) + '\n', encoding='utf8')
print('COMPILADO', out, charlas, 'charlas', len(lecciones), 'lecciones', len(personas), 'personas', round(out.stat().st_size / 1e6, 2), 'MB')
