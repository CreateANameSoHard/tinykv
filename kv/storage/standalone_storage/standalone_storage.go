package standalone_storage

import (
	"errors"
	"fmt"

	"github.com/Connor1996/badger"
	"github.com/pingcap-incubator/tinykv/kv/config"
	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

var errStorageNotStarted = errors.New("Storage not start")
var errEmptyStorage = errors.New("empty storage")

// StandAloneStorage is an implementation of `Storage` for a single-node TinyKV instance. It does not
// communicate with other nodes and all data is stored locally.
type StandAloneStorage struct {
	// Your Data Here (1).
	KvPath string
	Kv     *badger.DB
}

func NewStandAloneStorage(conf *config.Config) *StandAloneStorage {
	// Your Code Here (1).
	return &StandAloneStorage{KvPath: conf.DBPath}
}

func (s *StandAloneStorage) Start() error {
	// Your Code Here (1).
	if s == nil {
		return errEmptyStorage
	}
	s.Kv = engine_util.CreateDB(s.KvPath, false)
	return nil
}

func (s *StandAloneStorage) Stop() error {
	// Your Code Here (1).
	return s.Kv.Close()
}

func (s *StandAloneStorage) Reader(_ *kvrpcpb.Context) (storage.StorageReader, error) {
	if s.Kv == nil {
		return nil, errStorageNotStarted
	}
	return &standaloneReader{txn: s.Kv.NewTransaction(false)}, nil
}

func (s *StandAloneStorage) Write(_ *kvrpcpb.Context, batch []storage.Modify) error {
	if s.Kv == nil {
		return errStorageNotStarted
	}
	// wb obj
	var wb engine_util.WriteBatch
	for _, change := range batch {
		switch data := change.Data.(type) {
		case storage.Put:
			wb.SetCF(data.Cf, data.Key, data.Value)
		case storage.Delete:
			wb.DeleteCF(data.Cf, data.Key)
		default:
			return fmt.Errorf("unsupported modification type %T", change.Data)
		}
	}
	return wb.WriteToDB(s.Kv)
}

// standaloneReader uses the same Badger snapshot for point reads and scans.
type standaloneReader struct {
	txn *badger.Txn
}

func (r *standaloneReader) GetCF(cf string, key []byte) ([]byte, error) {
	value, err := engine_util.GetCFFromTxn(r.txn, cf, key)
	if err == badger.ErrKeyNotFound {
		return nil, nil
	}
	// empty value
	if err == nil && value == nil {
		return []byte{}, nil
	}
	return value, err
}

func (r *standaloneReader) IterCF(cf string) engine_util.DBIterator {
	return engine_util.NewCFIterator(cf, r.txn)
}

// Don’t forget to call `Discard()` for badger.Txn and close all iterators before discarding
func (r *standaloneReader) Close() {
	r.txn.Discard()
}
