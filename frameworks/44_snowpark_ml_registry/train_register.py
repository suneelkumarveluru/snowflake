"""Train a real scikit-learn model on separate train/holdout rows; register only after evaluation."""
import argparse
import re


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--connection',required=True); p.add_argument('--version',default='V1'); p.add_argument('--register',action='store_true'); a=p.parse_args()
    if not re.fullmatch(r'[A-Z][A-Z0-9_]{0,31}',a.version): p.error('Use an uppercase version identifier')
    from snowflake.snowpark import Session
    from sklearn.linear_model import LinearRegression
    from sklearn.metrics import mean_absolute_error
    from snowflake.ml.registry import Registry
    session=Session.builder.config('connection_name',a.connection).create()
    try:
        table=session.table('SF_FRAMEWORKS.F44_SNOWPARK_ML_REGISTRY.TRAINING_DATA')
        train=table.filter("SPLIT='TRAIN'").to_pandas(); test=table.filter("SPLIT='TEST'").to_pandas()
        if set(train.ID)&set(test.ID) or len(test)<2: raise ValueError('Invalid holdout separation')
        features=['FEATURE1','FEATURE2']; model=LinearRegression().fit(train[features],train.LABEL)
        mae=float(mean_absolute_error(test.LABEL,model.predict(test[features])))
        print(f'Holdout MAE: {mae:.6f}')
        if mae>=0.01: raise RuntimeError('Model quality gate failed; no registration')
        if a.register:
            registry=Registry(session=session,database_name='SF_FRAMEWORKS',schema_name='F44_SNOWPARK_ML_REGISTRY')
            version=registry.log_model(model,model_name='PORTFOLIO_REGRESSION',version_name=a.version,sample_input_data=train[features].head(5))
            version.set_metric('holdout_mae',mae)
            predictions=version.run(test[features],function_name='predict')
            print(predictions)
    finally: session.close()


if __name__=='__main__': main()
