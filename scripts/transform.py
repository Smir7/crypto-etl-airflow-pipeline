import pandas as pd
import logging

class CryptoTransformer:
    def __init__(self, raw_data: dict):
        self.raw_data = raw_data
        self.logger = logging.getLogger(__name__)

    def clean_data(self) -> pd.DataFrame:
        try:
            df = pd.DataFrame(self.raw_data).T.reset_index()
            df.columns = ['coin_id', 'usd_price', 'usd_24h_vol']

            df['usd_price'] = pd.to_numeric(df['usd_price'])
            df['usd_24h_vol'] = pd.to_numeric(df['usd_24h_vol'])

            df = df.rename(columns={
                'coin_id': 'coin_name',
                'usd_price': 'price_usd',
                'usd_24h_vol': 'volume_24h'
            })

            self.logger.info(f"Успешно обработано {len(df)} записей.")
            return df
        except Exception as e:
            self.logger.error(f"Ошибка трансформации: {e}")
            raise