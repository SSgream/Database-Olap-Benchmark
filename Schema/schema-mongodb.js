// ============================================================
// MONGODB MONGOSH SCRIPT - REVISED EMBEDDED DOCUMENT MODEL (v3)
// Studi Kasus: Satu Data Universitas Hasanuddin
// Penyelarasan dengan Schem Neosia, PostgreSQL v4, ClickHouse v3, & TPC-H 1.5.7
// Perubahan v3: Menyesuaikan bobot & nilai pada collection nilai_kelas ke 5
//               komponen asli Neosia (presensi, kuis, uh, uts, uas).
// ============================================================

// =========================
// DOMAIN AKADEMIK
// =========================

// 1. Collection: krs
// Grain: 1 dokumen = 1 dokumen KRS (dari kartu_rencana_studi Neosia)
db.createCollection("krs", {
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["id_kartu_rencana_studi", "mahasiswa", "prodi", "semester", "is_approved"],
      properties: {
        id_kartu_rencana_studi: { bsonType: ["long", "int"] },
        mahasiswa: {
          bsonType: "object",
          properties: {
            id_mahasiswa: { bsonType: ["long", "int"] },
            nim: { bsonType: "string" },
            nama_mahasiswa: { bsonType: "string" },
            angkatan: { bsonType: "int" },
            jenis_kelamin: { bsonType: "string" },
            prodi_kode: { bsonType: "string" }
          }
        },
        prodi: {
          bsonType: "object",
          properties: {
            prodi_kode: { bsonType: "string" },
            id_prodi_neosia: { bsonType: ["long", "int"] },
            nama_resmi: { bsonType: "string" },
            jenjang_nama: { bsonType: "string" },
            fakultas_nama: { bsonType: "string" }
          }
        },
        semester: {
          bsonType: "object",
          properties: {
            id_semester: { bsonType: ["long", "int"] },
            tahun: { bsonType: "int" },
            kode: { bsonType: "string" }
          }
        },
        is_approved: { bsonType: "bool" },
        is_current: { bsonType: "bool" },
        is_locked: { bsonType: "bool" },
        created_at: { bsonType: "date" }
      }
    }
  }
});

// Indeks standar pada Unique & kunci referensi entitas
db.krs.createIndex({ id_kartu_rencana_studi: 1 }, { unique: true, name: "ux_krs_id" });
db.krs.createIndex({ "mahasiswa.nim": 1 }, { name: "idx_krs_nim" });
db.krs.createIndex({ "prodi.prodi_kode": 1 }, { name: "idx_krs_prodi" });
db.krs.createIndex({ "semester.id_semester": 1 }, { name: "idx_krs_semester" });

// 2. Collection: nilai_kelas
// Grain: 1 dokumen = 1 pengambilan mata kuliah/kelas oleh mahasiswa + nilai (5 komponen asli Neosia)
db.createCollection("nilai_kelas", {
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["id_peserta_kelas", "id_kartu_rencana_studi", "mahasiswa", "kelas_kuliah", "mata_kuliah", "semester", "prodi", "is_approved"],
      properties: {
        id_peserta_kelas: { bsonType: ["long", "int"] },
        id_kartu_rencana_studi: { bsonType: ["long", "int"] },
        mahasiswa: {
          bsonType: "object",
          properties: {
            id_mahasiswa: { bsonType: ["long", "int"] },
            nim: { bsonType: "string" },
            nama_mahasiswa: { bsonType: "string" },
            angkatan: { bsonType: "int" },
            jenis_kelamin: { bsonType: "string" },
            jalur_masuk_nama: { bsonType: "string" },
            peminatan_nama: { bsonType: ["string", "null"] }
          }
        },
        prodi: {
          bsonType: "object",
          properties: {
            prodi_kode: { bsonType: "string" },
            id_prodi_neosia: { bsonType: ["long", "int"] },
            nama_resmi: { bsonType: "string" },
            jenjang_nama: { bsonType: "string" },
            fakultas_nama: { bsonType: "string" }
          }
        },
        kelas_kuliah: {
          bsonType: "object",
          properties: {
            id_kelas_kuliah: { bsonType: ["long", "int"] },
            nama_kelas: { bsonType: "string" },
            jenis_pertemuan: { bsonType: ["string", "null"] },
            ruang_nama: { bsonType: ["string", "null"] },
            gedung: { bsonType: ["string", "null"] },
            kapasitas: { bsonType: ["int", "null"] },
            hari: { bsonType: ["int", "null"] },
            jam_mulai: { bsonType: ["string", "null"] },
            jam_selesai: { bsonType: ["string", "null"] }
          }
        },
        mata_kuliah: {
          bsonType: "object",
          properties: {
            id_mata_kuliah: { bsonType: ["long", "int"] },
            nama_resmi: { bsonType: "string" },
            jenjang_nama: { bsonType: ["string", "null"] },
            kurikulum_nama: { bsonType: ["string", "null"] }
          }
        },
        semester: {
          bsonType: "object",
          properties: {
            id_semester: { bsonType: ["long", "int"] },
            tahun: { bsonType: "int" },
            kode: { bsonType: "string" }
          }
        },
        dosen_koordinator: {
          bsonType: ["object", "null"],
          properties: {
            id_dosen_neosia: { bsonType: ["long", "int", "null"] },
            id_pegawai_simpeg: { bsonType: ["int", "null"] },
            nip: { bsonType: ["string", "null"] },
            nidn: { bsonType: ["string", "null"] },
            nama: { bsonType: ["string", "null"] }
          }
        },
        bobot: {
          bsonType: "object",
          properties: {
            bobot_presensi: { bsonType: ["int", "null"] },
            bobot_kuis: { bsonType: ["int", "null"] },
            bobot_uh: { bsonType: ["int", "null"] },
            bobot_uts: { bsonType: ["int", "null"] },
            bobot_uas: { bsonType: ["int", "null"] }
          }
        },
        nilai: {
          bsonType: "object",
          properties: {
            nilai_presensi: { bsonType: ["decimal", "double", "null"] },
            nilai_kuis: { bsonType: ["decimal", "double", "null"] },
            nilai_uh: { bsonType: ["decimal", "double", "null"] },
            nilai_uts: { bsonType: ["decimal", "double", "null"] },
            nilai_uas: { bsonType: ["decimal", "double", "null"] },
            nilai_akhir: { bsonType: ["decimal", "double", "null"] }
          }
        },
        is_approved: { bsonType: "bool" },
        is_locked: { bsonType: "bool" },
        created_at: { bsonType: "date" }
      }
    }
  }
});

// Indeks standar pada Unique & kunci referensi entitas
db.nilai_kelas.createIndex({ id_peserta_kelas: 1 }, { unique: true, name: "ux_nilai_peserta_kelas" });
db.nilai_kelas.createIndex({ id_kartu_rencana_studi: 1 }, { name: "idx_nilai_krs" });
db.nilai_kelas.createIndex({ "mahasiswa.nim": 1 }, { name: "idx_nilai_nim" });
db.nilai_kelas.createIndex({ "kelas_kuliah.id_kelas_kuliah": 1 }, { name: "idx_nilai_kelas" });
db.nilai_kelas.createIndex({ "mata_kuliah.id_mata_kuliah": 1 }, { name: "idx_nilai_matkul" });
db.nilai_kelas.createIndex({ "semester.id_semester": 1 }, { name: "idx_nilai_semester" });
db.nilai_kelas.createIndex({ "prodi.prodi_kode": 1 }, { name: "idx_nilai_prodi" });
db.nilai_kelas.createIndex({ "dosen_koordinator.nip": 1 }, { name: "idx_nilai_dosen" });

// 3. Collection akademik lainnya
db.createCollection("presensi");
db.createCollection("penasihat_akademik");

// =========================
// DOMAIN HR / SIMPEG
// =========================

db.createCollection("riwayat_golongan");
db.createCollection("riwayat_jabatan_fungsional");
db.createCollection("riwayat_unit_kerja");
db.createCollection("riwayat_jenis_pegawai");
db.createCollection("riwayat_status_pegawai");
db.createCollection("riwayat_program_studi");
db.createCollection("riwayat_mutasi_struktural");
db.createCollection("riwayat_pendidikan");
