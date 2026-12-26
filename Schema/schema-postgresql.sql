-- ============================================================
-- POSTGRESQL DDL - REVISED STAR / GALAXY SCHEMA (v4)
-- Studi Kasus: Satu Data Universitas Hasanuddin
-- Penyelarasan dengan Schem Neosia, Evaluasi Semhas, & TPC-H 1.5.7
-- Perubahan v4: Menyesuaikan fact_nilai_kelas ke 5 komponen nilai & bobot
--               asli Neosia (presensi, kuis, uh, uts, uas).
-- ============================================================

-- =========================
-- CONFORMED DIMENSIONS
-- =========================

CREATE TABLE dim_prodi (
    prodi_key BIGSERIAL PRIMARY KEY,
    prodi_kode VARCHAR(50) UNIQUE,
    id_prodi_neosia BIGINT,
    id_prodi_simpeg INTEGER,
    nama_resmi VARCHAR(255),
    nama_singkat VARCHAR(255),
    jenjang_nama VARCHAR(100),
    fakultas_nama VARCHAR(255),
    jurusan_nama VARCHAR(255),
    is_eksakta BOOLEAN,
    is_active BOOLEAN
);

-- =========================
-- DIMENSI KEPEGAWAIAN (dim_pegawai dibuat sebelum dim_dosen agar FK valid)
-- =========================

CREATE TABLE dim_pegawai (
    pegawai_key BIGSERIAL PRIMARY KEY,
    id_pegawai INTEGER,
    nip VARCHAR(20) UNIQUE,
    nama VARCHAR(150),
    jenis_kelamin CHAR(1),
    agama_nama VARCHAR(30),
    status_nikah_nama VARCHAR(20),
    tempat_lahir VARCHAR(100),
    tanggal_lahir DATE,
    is_dosen BOOLEAN
);

CREATE TABLE dim_dosen (
    dosen_key BIGSERIAL PRIMARY KEY,
    id_dosen_neosia BIGINT,
    id_pegawai_simpeg INTEGER,
    pegawai_key BIGINT REFERENCES dim_pegawai(pegawai_key),
    nip VARCHAR(20),
    nidn VARCHAR(20),
    nama VARCHAR(150),
    prodi_key BIGINT REFERENCES dim_prodi(prodi_key),
    is_active BOOLEAN
);

-- =========================
-- DIMENSI AKADEMIK
-- =========================

CREATE TABLE dim_mahasiswa (
    mahasiswa_key BIGSERIAL PRIMARY KEY,
    id_mahasiswa BIGINT,
    nim VARCHAR(30) UNIQUE,
    nama_mahasiswa VARCHAR(150),
    angkatan SMALLINT,
    jenis_kelamin CHAR(1),
    tempat_lahir VARCHAR(100),
    tanggal_lahir DATE,
    kewarganegaraan VARCHAR(50),
    prodi_key BIGINT REFERENCES dim_prodi(prodi_key),
    jalur_masuk_nama VARCHAR(100),
    peminatan_nama VARCHAR(150),
    is_active BOOLEAN
);

CREATE TABLE dim_mata_kuliah (
    mata_kuliah_key BIGSERIAL PRIMARY KEY,
    id_mata_kuliah BIGINT,
    nama_resmi VARCHAR(255),
    prodi_key BIGINT REFERENCES dim_prodi(prodi_key),
    jenjang_nama VARCHAR(100),
    kurikulum_nama VARCHAR(150)
);

CREATE TABLE dim_kelas_kuliah (
    kelas_kuliah_key BIGSERIAL PRIMARY KEY,
    id_kelas_kuliah BIGINT,
    nama_kelas VARCHAR(150),
    mata_kuliah_key BIGINT REFERENCES dim_mata_kuliah(mata_kuliah_key),
    jenis_pertemuan VARCHAR(100),
    ruang_nama VARCHAR(150),
    gedung VARCHAR(100),
    kapasitas SMALLINT,
    hari SMALLINT,
    jam_mulai TIME,
    jam_selesai TIME
);

CREATE TABLE dim_semester (
    semester_key BIGSERIAL PRIMARY KEY,
    id_semester BIGINT,
    tahun SMALLINT,
    kode VARCHAR(20)
);

CREATE TABLE dim_tipe_kehadiran (
    tipe_kehadiran_key BIGSERIAL PRIMARY KEY,
    id_tipe_kehadiran INTEGER,
    nama VARCHAR(50),
    kode CHAR(3)
);

-- =========================
-- DIMENSI KEPEGAWAIAN LANJUTAN
-- =========================

CREATE TABLE dim_golongan (
    golongan_key BIGSERIAL PRIMARY KEY,
    golongan_kode VARCHAR(10) UNIQUE,
    pangkat VARCHAR(50)
);

CREATE TABLE dim_jabatan_fungsional (
    jabfung_key BIGSERIAL PRIMARY KEY,
    id_jabfung INTEGER,
    nama VARCHAR(200),
    tingkat INTEGER,
    batas_usia_pensiun INTEGER
);

CREATE TABLE dim_jabatan_struktural (
    jabstruk_key BIGSERIAL PRIMARY KEY,
    id_jabstruk INTEGER,
    nama VARCHAR(150),
    kelompok_nama VARCHAR(150),
    urutan INTEGER
);

CREATE TABLE dim_unit_kerja (
    unit_kerja_key BIGSERIAL PRIMARY KEY,
    unit_kerja_id VARCHAR(10) UNIQUE,
    nama VARCHAR(255),
    induk_kerja_nama VARCHAR(100),
    eselon INTEGER
);

CREATE TABLE dim_jenis_pegawai (
    jenis_pegawai_key BIGSERIAL PRIMARY KEY,
    id_jenis_pegawai SMALLINT,
    nama VARCHAR(255),
    tipe_kontrak VARCHAR(20)
);

CREATE TABLE dim_status_pegawai (
    status_pegawai_key BIGSERIAL PRIMARY KEY,
    id_status SMALLINT,
    nama VARCHAR(50)
);

CREATE TABLE dim_pendidikan (
    pendidikan_key BIGSERIAL PRIMARY KEY,
    id_pendidikan SMALLINT,
    nama VARCHAR(50)
);

-- =========================
-- FACT AKADEMIK (DIPERBAIKI)
-- =========================

-- Grain: 1 baris = 1 dokumen KRS (dari kartu_rencana_studi)
CREATE TABLE fact_krs (
    krs_key BIGSERIAL PRIMARY KEY,
    id_kartu_rencana_studi BIGINT UNIQUE,
    mahasiswa_key BIGINT REFERENCES dim_mahasiswa(mahasiswa_key),
    semester_key BIGINT REFERENCES dim_semester(semester_key),
    prodi_key BIGINT REFERENCES dim_prodi(prodi_key),
    is_approved BOOLEAN,
    is_current BOOLEAN,
    is_locked BOOLEAN,
    created_at TIMESTAMP
);

-- Indeks standar pada kolom Foreign Key
CREATE INDEX idx_fact_krs_mahasiswa ON fact_krs (mahasiswa_key);
CREATE INDEX idx_fact_krs_prodi ON fact_krs (prodi_key);
CREATE INDEX idx_fact_krs_semester ON fact_krs (semester_key);

-- Grain: 1 baris = 1 pengambilan mata kuliah/kelas oleh mahasiswa + nilai (5 komponen asli Neosia)
CREATE TABLE fact_nilai_kelas (
    nilai_kelas_key BIGSERIAL PRIMARY KEY,
    id_peserta_kelas BIGINT UNIQUE,
    krs_key BIGINT REFERENCES fact_krs(krs_key),
    mahasiswa_key BIGINT REFERENCES dim_mahasiswa(mahasiswa_key),
    kelas_kuliah_key BIGINT REFERENCES dim_kelas_kuliah(kelas_kuliah_key),
    mata_kuliah_key BIGINT REFERENCES dim_mata_kuliah(mata_kuliah_key),
    semester_key BIGINT REFERENCES dim_semester(semester_key),
    prodi_key BIGINT REFERENCES dim_prodi(prodi_key),
    dosen_koordinator_key BIGINT REFERENCES dim_dosen(dosen_key),
    bobot_presensi SMALLINT,
    bobot_kuis SMALLINT,
    bobot_uh SMALLINT,
    bobot_uts SMALLINT,
    bobot_uas SMALLINT,
    nilai_presensi DECIMAL(8,2),
    nilai_kuis DECIMAL(8,2),
    nilai_uh DECIMAL(8,2),
    nilai_uts DECIMAL(8,2),
    nilai_uas DECIMAL(8,2),
    nilai_akhir DECIMAL(8,2),
    is_approved BOOLEAN,
    is_locked BOOLEAN,
    created_at TIMESTAMP
);

-- Indeks standar pada kolom Foreign Key
CREATE INDEX idx_fact_nilai_krs ON fact_nilai_kelas (krs_key);
CREATE INDEX idx_fact_nilai_mahasiswa ON fact_nilai_kelas (mahasiswa_key);
CREATE INDEX idx_fact_nilai_kelas ON fact_nilai_kelas (kelas_kuliah_key);
CREATE INDEX idx_fact_nilai_matkul ON fact_nilai_kelas (mata_kuliah_key);
CREATE INDEX idx_fact_nilai_semester ON fact_nilai_kelas (semester_key);
CREATE INDEX idx_fact_nilai_prodi ON fact_nilai_kelas (prodi_key);
CREATE INDEX idx_fact_nilai_dosen ON fact_nilai_kelas (dosen_koordinator_key);

CREATE TABLE fact_presensi (
    presensi_key BIGSERIAL PRIMARY KEY,
    mahasiswa_key BIGINT REFERENCES dim_mahasiswa(mahasiswa_key),
    kelas_kuliah_key BIGINT REFERENCES dim_kelas_kuliah(kelas_kuliah_key),
    pertemuan_ke INTEGER,
    tanggal_pertemuan DATE,
    tipe_kehadiran_key BIGINT REFERENCES dim_tipe_kehadiran(tipe_kehadiran_key),
    hadir_flag BOOLEAN
);

CREATE TABLE fact_penasihat_akademik (
    pa_key BIGSERIAL PRIMARY KEY,
    mahasiswa_key BIGINT REFERENCES dim_mahasiswa(mahasiswa_key),
    dosen_key BIGINT REFERENCES dim_dosen(dosen_key),
    semester_key BIGINT REFERENCES dim_semester(semester_key),
    is_active BOOLEAN
);

-- =========================
-- FACT KEPEGAWAIAN
-- =========================

CREATE TABLE fact_riwayat_golongan (
    riwayat_golongan_key BIGSERIAL PRIMARY KEY,
    pegawai_key BIGINT REFERENCES dim_pegawai(pegawai_key),
    golongan_key BIGINT REFERENCES dim_golongan(golongan_key),
    tmt_golongan DATE,
    no_sk VARCHAR(100),
    tgl_sk DATE,
    is_aktif BOOLEAN
);

CREATE TABLE fact_riwayat_jabatan_fungsional (
    riwayat_jabfung_key BIGSERIAL PRIMARY KEY,
    pegawai_key BIGINT REFERENCES dim_pegawai(pegawai_key),
    jabfung_key BIGINT REFERENCES dim_jabatan_fungsional(jabfung_key),
    tmt_jabatan DATE,
    angka_kredit DOUBLE PRECISION,
    is_aktif BOOLEAN
);

CREATE TABLE fact_riwayat_unit_kerja (
    riwayat_unitkerja_key BIGSERIAL PRIMARY KEY,
    pegawai_key BIGINT REFERENCES dim_pegawai(pegawai_key),
    unit_kerja_key BIGINT REFERENCES dim_unit_kerja(unit_kerja_key),
    tmt DATE,
    no_sk VARCHAR(40),
    is_aktif BOOLEAN
);

CREATE TABLE fact_riwayat_jenis_pegawai (
    riwayat_jenispeg_key BIGSERIAL PRIMARY KEY,
    pegawai_key BIGINT REFERENCES dim_pegawai(pegawai_key),
    jenis_pegawai_key BIGINT REFERENCES dim_jenis_pegawai(jenis_pegawai_key),
    no_sk VARCHAR(100),
    tgl_sk DATE,
    is_aktif BOOLEAN
);

CREATE TABLE fact_riwayat_status_pegawai (
    riwayat_status_key BIGSERIAL PRIMARY KEY,
    pegawai_key BIGINT REFERENCES dim_pegawai(pegawai_key),
    status_pegawai_key BIGINT REFERENCES dim_status_pegawai(status_pegawai_key),
    no_sk VARCHAR(50),
    tgl_sk DATE,
    is_aktif BOOLEAN
);

CREATE TABLE fact_riwayat_program_studi (
    riwayat_prodi_key BIGSERIAL PRIMARY KEY,
    pegawai_key BIGINT REFERENCES dim_pegawai(pegawai_key),
    prodi_key BIGINT REFERENCES dim_prodi(prodi_key),
    tmt DATE,
    no_sk VARCHAR(60),
    is_aktif BOOLEAN
);

CREATE TABLE fact_riwayat_mutasi_struktural (
    riwayat_mutasi_key BIGSERIAL PRIMARY KEY,
    pegawai_key BIGINT REFERENCES dim_pegawai(pegawai_key),
    jabstruk_key BIGINT REFERENCES dim_jabatan_struktural(jabstruk_key),
    tanggal_mulai DATE,
    tanggal_selesai DATE,
    is_jbt_aktif BOOLEAN,
    status_pejabat VARCHAR(100)
);

CREATE TABLE fact_riwayat_pendidikan (
    riwayat_pendidikan_key BIGSERIAL PRIMARY KEY,
    pegawai_key BIGINT REFERENCES dim_pegawai(pegawai_key),
    pendidikan_key BIGINT REFERENCES dim_pendidikan(pendidikan_key),
    nama_sekolah VARCHAR(255),
    jurusan VARCHAR(255),
    tahun_masuk VARCHAR(4),
    tahun_lulus VARCHAR(4),
    negara_nama VARCHAR(100),
    is_terakhir BOOLEAN
);

-- =========================
-- KOMENTAR DOKUMENTASI
-- =========================

COMMENT ON TABLE fact_krs IS 'Grain: 1 baris = 1 dokumen KRS (dari kartu_rencana_studi Neosia)';
COMMENT ON TABLE fact_nilai_kelas IS 'Grain: 1 baris = 1 pengambilan mata kuliah/kelas oleh mahasiswa beserta 5 komponen nilai & bobot aktual';
COMMENT ON COLUMN dim_dosen.pegawai_key IS 'Penghubung eksplisit ke domain kepegawaian (dim_pegawai)';
COMMENT ON COLUMN dim_mahasiswa.prodi_key IS 'Prodi asal mahasiswa';
COMMENT ON COLUMN fact_krs.prodi_key IS 'Prodi penyelenggara KRS (dari prodi_semester)';
COMMENT ON COLUMN fact_nilai_kelas.prodi_key IS 'Prodi penyelenggara kelas';
