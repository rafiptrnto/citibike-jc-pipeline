"""Sumber diagram arsitektur, pipeline, dan ERD pada laporan. Jalankan dari folder docs/gambar: python buat_diagram.py"""
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
plt.rcParams.update({'font.family':'Arial','font.size':9})
NAMA = {'etl': 'pipeline_etl', 'elt': 'pipeline_elt'}
ETL,ELT,AB='#1a66c9','#d9601a','#444'
def kanvas(w,h):
    f,a=plt.subplots(figsize=(w,h)); a.set_xlim(0,w*10); a.set_ylim(0,h*10); a.axis('off'); f.subplots_adjust(0,0,1,1); return f,a
def kotak(a,x,y,w,h,judul,isi='',c='#444',bg='white',fs=8.6):
    a.add_patch(FancyBboxPatch((x,y),w,h,boxstyle='round,pad=0,rounding_size=1',fc=bg,ec=c,lw=1.3))
    n=isi.count('\n')+1 if isi else 0
    if isi:
        a.text(x+w/2,y+h-1.3,judul,ha='center',va='top',weight='bold',fontsize=fs+.4,color=c); a.text(x+w/2,y+(h-3.2)/2+.1,isi,ha='center',va='center',fontsize=fs-.6,linespacing=1.25)
    else: a.text(x+w/2,y+h/2,judul,ha='center',va='center',weight='bold',fontsize=fs,color=c)
def panah(a,p,q,c='#444',t='',dx=0,dy=1,ls='-',rad=0):
    a.annotate('',xy=q,xytext=p,arrowprops=dict(arrowstyle='-|>',color=c,lw=1.5,ls=ls,shrinkA=0,shrinkB=0,connectionstyle=f'arc3,rad={rad}'))
    if t: a.text((p[0]+q[0])/2+dx,(p[1]+q[1])/2+dy,t,fontsize=7.6,color=c,ha='center',va='center',bbox=dict(fc='white',ec='none',pad=.6))
def simpan(f,n): f.savefig(f'{NAMA.get(n, n)}.png', dpi=230); plt.close(f)

# 3.1 arsitektur
f,a=plt.subplots(figsize=(8,6.7)); a.set_xlim(0,80); a.set_ylim(0,84); a.axis('off'); f.subplots_adjust(0,0,1,1)
kotak(a,2,69,24,12,'1a. Trip Citi Bike','S3, CSV dalam ZIP\n13 kolom, bulanan'); kotak(a,28,69,24,12,'1b. GBFS 2.3','API JSON\nsnapshot tiap 10 menit'); kotak(a,54,69,24,12,'1c. Open-Meteo','API JSON\ncuaca per jam, harian')
a.text(2,82,'1. SUMBER DATA',weight='bold',fontsize=9)
a.plot([14,14,66,66],[69,66,66,69],color=AB,lw=1.3); a.plot([40,40],[69,66],color=AB,lw=1.3)
panah(a,(19,66),(19,60),ETL,'extract (requests)'); panah(a,(61,66),(61,60),ELT,'extract (requests)')
EB,LB='#eaf2fd','#fdf0e8'
kotak(a,2,40,34,20,'2. PIPELINE ETL (Python, pandas)','etl/extract.py: ambil dan arsipkan\netl/transform.py: cleaning, fitur\netl/validate.py: enam aturan\netl/load.py: upsert\n[log] etl_extract_log, etl_log_run',ETL,EB)
kotak(a,44,40,34,20,'3. PIPELINE ELT (SQL di database)','elt/load.py: COPY data mentah\nsql/elt/01 sampai 06: staging, join,\nfitur, agregat, validasi\n[log] raw_elt.load_batch,\nmeta.load_log, meta.transform_log',ELT,LB)
kotak(a,2,24,15,10,'4a. DATA LAKE','data/raw/etl/\ntrips, gbfs, weather',ETL,'white',7.9)
panah(a,(9.5,40),(9.5,34),ETL,'simpan asli',dx=0,dy=0)
kotak(a,19,20,19,14,'5a. WAREHOUSE ETL','PostgreSQL 17 (Supabase)\nschema public: fakta,\n3 dimensi; dash',ETL,'white',7.9)
panah(a,(28,40),(28,34),ETL,'upsert',dx=0,dy=0)
kotak(a,44,20,34,14,'4b. DATA LAKE + 5b. WAREHOUSE ELT','PostgreSQL 17 (Supabase, proyek terpisah)\nraw_elt  >  staging  >  elt / mart\nmeta (log), dash',ELT,'white',7.9)
panah(a,(53,40),(53,34),ELT,'COPY',dx=0,dy=0); panah(a,(69,34),(69,40),ELT); panah(a,(71.5,40),(71.5,34),ELT,'transform SQL',dx=-1,dy=0)
kotak(a,2,4,22,10,'6a. DASHBOARD ETL','Data Studio, 2 halaman',ETL); kotak(a,29,4,22,10,'6c. ETL VS ELT','Data Studio, 3 halaman'); kotak(a,56,4,22,10,'6b. DASHBOARD ELT','Data Studio, 2 halaman',ELT)
panah(a,(24,20),(16,14),ETL,'konektor PostgreSQL',dx=-7,dy=0); panah(a,(33,20),(37,14),ETL); panah(a,(50,20),(44,14),ELT); panah(a,(66,20),(67,14),ELT,'konektor PostgreSQL',dx=1,dy=0)
for x,c,t in ((3,ETL,'jalur ETL'),(20,ELT,'jalur ELT'),(37,AB,'sumber/dipakai bersama')): a.plot([x,x+4],[1.6,1.6],color=c,lw=2.4); a.text(x+5,1.6,t,va='center',fontsize=8)
a.text(61,1.6,'[log] = titik pencatatan log',va='center',fontsize=8,ha='left')
simpan(f,'arsitektur')

def alir(nama,c,bg,langkah):
    f,a=kanvas(8,3.9); w,h=24,16
    for i,(j,t) in enumerate(langkah):
        kol=i%3; x=1+kol*27; y=21.5 if i<3 else 1.2
        if i>=3: x=1+(2-kol)*27
        kotak(a,x,y,w,h,j,t,c,bg if i%2==0 else 'white',9.4)
        if i in(0,1): panah(a,(x+w,y+h/2),(x+27,y+h/2),c)
        if i==2: panah(a,(x+w/2,21.5),(x+w/2,17.2),c)
        if i in(3,4): panah(a,(x,y+h/2),(x-3,y+h/2),c)
    simpan(f,nama)
alir('etl',ETL,'#eaf2fd',[('1. Extract','extract_etl_source1..3\nZIP dan JSON asli disimpan\nke data/raw/etl\n196.122 trip mentah'),
 ('2. Cleaning','duplikat ride_id: 0\ndurasi tidak wajar: -91\nmissing per tipe kolom\ncapping IQR: 14.696 trip'),
 ('3. Standarisasi','snake_case, tipe data\nmin-max 4 kolom\nencoding ordinal dan label'),
 ('4. Enrichment','agregasi stasiun x 30 menit\nleft join cuaca per jam\nfitur baru\n316.224 baris'),
 ('5. Validasi','enam aturan sebelum\ndan sesudah transformasi\nhasil ke etl_validasi'),
 ('6. Load','dimensi lalu fakta\nupsert ON CONFLICT\n5.000 baris per batch\nlog ke etl_log_run')])
alir('elt',ELT,'#fdf0e8',[('1. Extract','sumber sama dengan ETL\nsemua nilai tetap teks\ntanpa konversi tipe'),
 ('2. Load ke raw_elt','COPY, tambah _loaded_at\ndan _source_file\n196.122 trip mentah\ncatatan: load_batch'),
 ('3. raw ke staging','ROW_NUMBER, COALESCE\nPERCENTILE_CONT, CASE\n196.031 trip bersih'),
 ('4. Join ke fakta','date_bin 30 menit\nleft join cuaca\nupsert elt.fact\n316.224 baris bertrip'),
 ('5. Mart','VIEW mart.fakta_fitur\nmart.trip_fitur_30min\nmart.harian: LAG, AVG OVER'),
 ('6. Validasi dan metadata','sembilan cek SQL,\nenam kategori\nmeta.validasi, meta.load_log')])

# 5.1 ERD
f,a=kanvas(8,8.2)
def tabel(x,ytop,w,nama,rows,c,lh=2.15):
    h=3.4+len(rows)*lh+.8
    a.add_patch(plt.Rectangle((x,ytop-h),w,h,fc='white',ec=c,lw=1.3)); a.add_patch(plt.Rectangle((x,ytop-3.4),w,3.4,fc=c,ec=c))
    a.text(x+w/2,ytop-1.8,nama,color='white',weight='bold',ha='center',va='center',fontsize=8.6)
    for i,(k,n,t) in enumerate(rows):
        y=ytop-3.4-.4-(i+.5)*lh; a.text(x+.8,y,k,fontsize=6.9,weight='bold',color=c,va='center'); a.text(x+5.2,y,n,fontsize=7.1,va='center',weight='bold' if k else 'normal'); a.text(x+w-.8,y,t,fontsize=6.7,va='center',ha='right',color='#666')
    return ytop-h
fk='''PK,FK station_id text|PK waktu timestamp|FK tanggal date| jam smallint| hari smallint| akhir_pekan boolean| suhu_c real| hujan_mm real| angin_kmh real| trips_keluar integer| trips_masuk integer| trips_total integer| net_flow_trip integer| trips_member integer| trips_ebike integer| trips_outlier integer| durasi_rata2_menit real| sepeda_awal integer| sepeda_tersedia integer| ebike_tersedia integer| dok_tersedia integer| sepeda_rusak integer| dok_rusak integer| sepeda_rata2, dok_rata2 real| net_flow_status integer| kosong, penuh boolean| rasio_isi real| jam_sibuk boolean| kategori_waktu text| kategori_waktu_kode smallint| suhu_, angin_, hujan_norm real| trips_keluar_norm real| n_snapshot integer| snapshot_terakhir timestamptz| sumber (dihitung) text| loaded_at timestamptz'''
def pr(s):
    o=[]
    for r in s.split('|'):
        k,_,rest=r.partition(' '); n,_,t=rest.rpartition(' '); o.append((k,n,t))
    return o
tabel(26,81.3,28,'fact_station_30min',pr(fk),ETL,2.1)
tabel(1,79,20,'dim_station',pr('PK station_id text| live_station_id text| station_name text| wilayah text| wilayah_kode smallint| capacity integer| lat float8| lng float8| in_live_feed boolean| metode_pemetaan text| updated_at timestamptz'),AB)
tabel(59,79,20,'dim_date',pr('PK tanggal date| tahun smallint| kuartal smallint| bulan smallint| nama_bulan text| minggu_iso smallint| hari smallint| nama_hari text| akhir_pekan boolean'),AB)
tabel(59,34,20,'weather_hourly',pr('PK hour_ts timestamp| suhu_c real| hujan_mm real| angin_kmh real| sumber_api text| loaded_at timestamptz'),AB)
for x1,x2,y,ls in ((21,26,68,'-'),(59,54,68,'-'),(59,54,26,'--')):
    a.plot([x1,x2],[y,y],color=AB,lw=1.4,ls=ls); s=1 if x2>x1 else -1
    a.text(x1+.7*s,y+1.2,'1',fontsize=8.5,weight='bold',ha='center'); a.text(x2-.8*s,y+1.2,'N',fontsize=8.5,weight='bold',ha='center')
a.text(1,40,'Garis utuh: FOREIGN KEY\n(station_id, tanggal)\n\nGaris putus: join logis\njam yang sama tanpa FK\n\nPK = primary key\nFK = foreign key',fontsize=7.8,va='top',linespacing=1.35)
simpan(f,'erd')
