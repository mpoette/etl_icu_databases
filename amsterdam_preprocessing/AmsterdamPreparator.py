from pathlib import Path

import pandas as pd
import polars as pl

from database_processing.datapreparator import DataPreparator
from database_processing.newmedicationprocessor import NewMedicationProcessor

class AmsterdamPreparator(DataPreparator):
    def __init__(self,
                 admission_pth,
                 drugitems_pth,
                 numericitems_pth,
                 listitems_pth):
        """
        Each *_pth argument is the file name of an AmsterdamUMCdb table in the
        source folder ('numericitems.csv.gz'). Without extension, it is also
        the table name when the source is PostgreSQL.
        """
        super().__init__(dataset='amsterdam', col_stayid='admissionid')
        # No csv folder is needed when the tables come from postgres.
        source_pth = self.source_pth or ''
        self.table_pths = [admission_pth, drugitems_pth, listitems_pth, numericitems_pth]
        self.admission_pth = source_pth + admission_pth
        self.drugitems_pth = source_pth + drugitems_pth
        self.numericitems_pth = source_pth + numericitems_pth
        self.listitems_pth = source_pth + listitems_pth

        self.admission_parquet_pth = self.raw_as_parquet_pth + self._get_name_as_parquet(admission_pth)
        self.drugitems_parquet_pth = self.raw_as_parquet_pth + self._get_name_as_parquet(drugitems_pth)
        self.numericitems_parquet_pth = self.raw_as_parquet_pth + self._get_name_as_parquet(numericitems_pth)
        self.listitems_parquet_pth = self.raw_as_parquet_pth + self._get_name_as_parquet(listitems_pth)

        self.ts_savepath = f'{self.savepath}/numericitems.parquet'
        self.listitems_savepath = f'{self.savepath}/listitems.parquet'
        self.gcs_savepath = f'{self.savepath}/glasgow_coma_scores.parquet'
        self.limitation_savepath = f'{self.savepath}/treatment_limitation.parquet'
        self.col_los = 'lengthofstay'
        self.unit_los = 'hour'

    def raw_tables_to_parquet(self):
        """
        Writes the raw AmsterdamUMCdb tables to parquet, once (existing files
        are kept). Depending on sources.amsterdam.type in paths.json, the
        tables come from the csv.gz files of the release (latin-1 encoded) or
        from a PostgreSQL database (schema set by sources.amsterdam.postgres.schema,
        tables admissions, drugitems, listitems, numericitems, which can be
        renamed with "tables"). The parquet files are the same in both cases.
        """
        schema = (self.pg_cfg or {}).get('schema', 'public')
        self.convert_raw_tables(
            [(pth, schema, self._get_name_as_parquet(pth).removesuffix('.parquet'))
             for pth in self.table_pths],
            astype_dic={},
            encoding='ISO-8859-1')

    def gen_labels(self):
        print('Labels...')
        admissions = (pl.scan_parquet(self.admission_parquet_pth)
                      .with_columns(
                          pl.lit('Amsterdam University medical center').alias('care_site'),
                          pl.duration(seconds=pl.col(self.col_los).mul(self.seconds_in_an_hour)).alias(self.col_los)
                          )
                      )
        
        return self.save(admissions, self.labels_savepath)

    def gen_medication(self):
        print('Medications...')
        self.get_labels(lazy=True)
        
        labels = self.labels.select('admissionid', 'lengthofstay')
        
        drugitems = (pl.scan_parquet(self.drugitems_parquet_pth)
                     .select('admissionid',
                             'item',
                             'start',
                             'stop',
                             'dose',
                             'doseunit'))
        
        dose_unit_conversions = {
            'g': {"omop_code": "mg",
                      "mul": 1e3},
            'µg': {'omop_code': 'mg',
                    'mul': 0.001},
            }
        
        self.nmp = NewMedicationProcessor('amsterdam',
                                          lf_med=drugitems,
                                          lf_labels=labels,
                                          col_pid='admissionid',
                                          col_med='item',
                                          col_start='start',
                                          col_end='stop',
                                          col_los='lengthofstay',
                                          col_dose='dose',
                                          col_dose_unit='doseunit',
                                          col_route=None,
                                          unit_offset='milisecond',
                                          dose_unit_conversion_dic=dose_unit_conversions
                                        )
        med = self.nmp.run()
        return self.save(med, self.med_savepath)

    # Treatment limitation ("Beleid", listitems 10673): level II = limitation,
    # level III = withdrawal of treatment. Same rule as the DyPO-ICU
    # Amsterdam script (lim = first II or III, arret = first III), timed at
    # the registration of the decision (registeredat).
    BELEID_ITEMID = 10673
    BELEID_LIMITATION = ['II', 'III']
    BELEID_WITHDRAWAL = ['III']

    @classmethod
    def treatment_limitation(cls, lf_listitems, lf_admissions):
        """
        One row per admission with a decision: hours from ICU admission to
        the first limitation (lim_h) and to the first withdrawal (arret_h).
        """
        ms_in_an_hour = 3_600_000
        lf = (lf_listitems
              .filter(pl.col('itemid') == cls.BELEID_ITEMID)
              .select('admissionid', 'value', 'registeredat')
              .join(lf_admissions.select('admissionid', 'admittedat'),
                    on='admissionid')
              .with_columns(
                  t=(pl.col('registeredat') - pl.col('admittedat')) / ms_in_an_hour))
        return (lf.group_by('admissionid')
                  .agg(lim_h=pl.col('t').filter(
                           pl.col('value').is_in(cls.BELEID_LIMITATION)).min(),
                       arret_h=pl.col('t').filter(
                           pl.col('value').is_in(cls.BELEID_WITHDRAWAL)).min())
                  .filter(pl.col('lim_h').is_not_null()
                          | pl.col('arret_h').is_not_null()))

    def gen_treatment_limitation(self):
        print('Treatment limitation (Beleid)...')
        lf = self.treatment_limitation(pl.scan_parquet(self.listitems_parquet_pth),
                                       pl.scan_parquet(self.admission_parquet_pth))
        df = lf.collect(engine="streaming")
        print(f'   admissions with a limitation: {df["lim_h"].is_not_null().sum()} | '
              f'with a withdrawal: {df["arret_h"].is_not_null().sum()}')
        return self.save(df, self.limitation_savepath)

    # itemids used by _compute_gcs (eye, motor, verbal).
    GCS_EYE_ITEMIDS = [6732, 13077, 14470, 16628, 19635, 19638]
    GCS_MOTOR_ITEMIDS = [6734, 13072, 14476, 16634, 19636, 19639]
    GCS_VERBAL_ITEMIDS = [6735, 13066, 14482, 16640, 19637, 19640]

    def _kept_timeseries_items(self):
        """
        Amsterdam item names listed in timeseries_variables.csv. Same list as
        TimeseriesProcessor.kept_ts, which filters the data at step 2.
        """
        ts_variables = pd.read_csv(self.user_input_pth + 'timeseries_variables.csv',
                                   sep=';')
        return ts_variables['amsterdam'].dropna().to_list()

    def gen_listitems_timeseries(self):
        print('Listitems ts...')
        self.get_labels(lazy=True)

        lf_listitems = (pl.scan_parquet(self.listitems_parquet_pth)
                        .select('admissionid',
                                'item',
                                'itemid',
                                'value',
                                'valueid',
                                'measuredat')
                        .pipe(self.pl_prepare_tstable,
                              col_offset='measuredat',
                              col_variable='item',
                              col_value='value',
                              unit_offset='millisecond',
                              unit_los='hour'))

        # Only the GCS items are collected in memory to compute the score.
        gcs_itemids = (self.GCS_EYE_ITEMIDS
                       + self.GCS_MOTOR_ITEMIDS
                       + self.GCS_VERBAL_ITEMIDS)
        df_gcs_items = (lf_listitems
                        .filter(pl.col('itemid').is_in(gcs_itemids))
                        .select('admissionid', self.col_offset, 'valueid', 'itemid')
                        .collect(engine="streaming")
                        .to_pandas())

        df_gcs = self._compute_gcs(df_gcs_items)
        self.save(df_gcs, self.gcs_savepath)

        # The full listitems table is streamed to disk.
        self.save(lf_listitems.drop('valueid', 'itemid'), self.listitems_savepath)

    def _compute_gcs(self, df):
        """
        The Glasgow Coma Scores are not provided in the raw dataset. 
        They can be computed. See the sql file on he Amsterdam GitHub:
        https://github.com/AmsterdamUMC/AmsterdamUMCdb/blob/master/amsterdamumcdb/sql/common/gcs.sql
        """
        df = df.set_index(["admissionid", self.col_offset])[['valueid', 'itemid']]

        df_eye = df.loc[df.itemid.isin(self.GCS_EYE_ITEMIDS), :].copy()
        df_motor = df.loc[df.itemid.isin(self.GCS_MOTOR_ITEMIDS), :].copy()
        df_verbal = df.loc[df.itemid.isin(self.GCS_VERBAL_ITEMIDS), :].copy()

        df_eye.loc[df_eye.itemid.isin([6732]), 'valueid'] = 5 - df_eye.loc[df_eye.itemid.isin([6732]), 'valueid']
        df_eye.loc[df_eye.itemid.isin([14470, 16628, 19635]), 'valueid'] -= 4
        df_eye.loc[df_eye.itemid.isin([19638]), 'valueid'] -= 8
        df_eye = df_eye.drop(columns="itemid")
        df_eye = df_eye.rename(columns={"valueid":"eyes_score"})

        df_motor.loc[df_motor.itemid.isin([6734]), 'valueid'] = 5 - df_motor.loc[df_motor.itemid.isin([6734]), 'valueid']
        df_motor.loc[df_motor.itemid.isin([14476, 16634, 19636]), 'valueid'] -= 6
        df_motor.loc[df_motor.itemid.isin([19639]), 'valueid'] -= 12
        df_motor = df_motor.drop(columns="itemid")
        df_motor = df_motor.rename(columns={"valueid":"motor_score"})
           
        df_verbal.loc[df_verbal.itemid.isin([6735]), 'valueid'] = 6 - df_verbal.loc[df_verbal.itemid.isin([6735]), 'valueid']
        df_verbal.loc[df_verbal.itemid.isin([14482, 16640, 19637]), 'valueid'] -= 5
        df_verbal.loc[df_verbal.itemid.isin([19640]), 'valueid'] -= 15
        df_verbal.loc[df_verbal.valueid < 1] = 1
        df_verbal = df_verbal.drop(columns="itemid")
        df_verbal = df_verbal.rename(columns={"valueid":"verbal_score"})

        df_gcs = (df_eye.join(df_motor)
                        .join(df_verbal))
        df_gcs["gcs_score"] = df_gcs.sum(1, min_count=3)
        return df_gcs.reset_index()


    def gen_num_timeseries(self):
        print('numericitems...')
        self.get_labels(lazy=True)

        # Only the items used at step 2 are kept, and the result is streamed
        # to disk (sink_parquet) instead of being collected in memory.
        lf = (pl.scan_parquet(self.numericitems_parquet_pth)
              .select('admissionid', 'item', 'value', 'measuredat')
              .pipe(self.pl_prepare_tstable,
                    keepvars=self._kept_timeseries_items(),
                    col_offset='measuredat',
                    col_variable='item',
                    col_value='value',
                    unit_offset='millisecond',
                    unit_los='hour'))

        self.save(lf, self.ts_savepath)
