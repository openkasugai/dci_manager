// Copyright 2026 NTT, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package utils

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	//nolint:stylecheck // ST1019: intentional import as another name
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"k8s.io/cli-runtime/pkg/printers"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"

	examplecomv1 "resource-pool-manager/api/v1"

	goccy "github.com/goccy/go-yaml"
)

var (
	errElementsNotEqual      = errors.New("elements doesn't equal")
	errInvalidPathIsInputted = errors.New("invalid path is inputted")
	errFailedToConvert       = errors.New("failed to convert")
)

func decodeManifest(fileName string) (obj runtime.Object, err error) {
	data, err := os.ReadFile(fileName)
	if err != nil {
		return obj, err
	}
	decode := scheme.Codecs.UniversalDeserializer().Decode
	obj, _, err = decode(data, nil, nil)
	return obj, err
}

func DeployWithObjectMeta(ctx context.Context, k8sClient client.Client, paths ...string) (map[string]any, error) {
	ret := make(map[string]any)
	for _, p := range paths {
		if f, err := os.Stat(p); !os.IsNotExist(err) {
			if f.IsDir() {
				var objs map[string]any
				objs, err = deployFromDirectoryWithObjectMeta(ctx, k8sClient, p)
				if err != nil {
					return nil, err
				}
				for k, v := range objs {
					ret[k] = v
				}
			} else {
				var obj runtime.Object
				obj, err = decodeManifest(p)
				if err != nil {
					return nil, err
				}
				ret[p] = obj
				err = deployWithObjectMeta(ctx, k8sClient, obj)
				if err != nil {
					return nil, err
				}
			}
		} else {
			return nil, err
		}
	}

	return ret, nil
}

func deployFromDirectoryWithObjectMeta(ctx context.Context, k8sClient client.Client, dirPath string) (map[string]any, error) {
	ret := make(map[string]any)

	files, err := os.ReadDir(dirPath)
	if err != nil {
		return ret, err
	}

	paths := make([]string, 0)
	for _, f := range files {
		fName := f.Name()
		ext := filepath.Ext(fName)
		if ext == ".yaml" {
			paths = append(paths, filepath.Join(dirPath, fName))
		}
	}
	return DeployWithObjectMeta(ctx, k8sClient, paths...)
}

func deployWithObjectMeta(ctx context.Context, cli client.Client, resource runtime.Object) error {
	const updateChallengeNum = 5

	switch r := resource.(type) {
	case *examplecomv1.LogicalServer:
		dep := &examplecomv1.LogicalServer{}
		dep.ObjectMeta = r.ObjectMeta
		dep.Spec = r.Spec
		if err := cli.Create(ctx, dep); err != nil {
			return err
		}
		var err error
		for range updateChallengeNum {
			dep = &examplecomv1.LogicalServer{}
			srcInfo := types.NamespacedName{Namespace: r.Namespace, Name: r.Name}
			if cli.Get(ctx, srcInfo, dep) != nil {
				continue
			}
			dep.Status = r.Status
			err = cli.Status().Update(ctx, dep)
			if err == nil {
				break
			}
			time.Sleep(time.Millisecond * 100)
		}
		return err

	case *examplecomv1.TenantLogicalInfra:
		dep := &examplecomv1.TenantLogicalInfra{}
		dep.ObjectMeta = r.ObjectMeta
		dep.Spec = r.Spec
		if err := cli.Create(ctx, dep); err != nil {
			return err
		}
		var err error
		for range updateChallengeNum {
			dep = &examplecomv1.TenantLogicalInfra{}
			srcInfo := types.NamespacedName{Namespace: r.Namespace, Name: r.Name}
			if cli.Get(ctx, srcInfo, dep) != nil {
				continue
			}
			dep.Status = r.Status
			err = cli.Status().Update(ctx, dep)
			if err == nil {
				break
			}
			time.Sleep(time.Millisecond * 100)
		}
		return err

	default:
		dep := r.(client.Object)
		if err := cli.Create(ctx, dep); err != nil {
			return err
		}
	}

	return nil
}

func Check(expResource, actResource client.Object, keys ...string) error {
	actResource.GetObjectKind().SetGroupVersionKind(expResource.GetObjectKind().GroupVersionKind())

	y := printers.YAMLPrinter{}

	var expByte bytes.Buffer
	err := y.PrintObj(expResource, &expByte)
	if err != nil {
		return err
	}

	var actByte bytes.Buffer
	err = y.PrintObj(actResource, &actByte)
	if err != nil {
		return err
	}

	for _, key := range keys {
		if key[0] != '.' {
			return errInvalidPathIsInputted
		}

		key = key[1:]

		var expMap map[any]any
		var actMap map[any]any

		if key == "" {
			err = parseKey(expByte.String(), "", &expMap)
			if err != nil {
				return err
			}
			err = parseKey(actByte.String(), "", &actMap)
			if err != nil {
				return err
			}
			if msg, res := recursiveCompare(key, expMap, actMap); !res {
				return fmt.Errorf("%w : %v", errElementsNotEqual, msg)
			}
		} else {
			spKey := strings.Split(key, ".")
			if len(spKey) == 1 {
				err = parseKey(expByte.String(), "", &expMap)
				if err != nil {
					return err
				}
				err = parseKey(actByte.String(), "", &actMap)
				if err != nil {
					return err
				}
				if msg, res := recursiveCompare(key, expMap[key], actMap[key]); !res {
					return fmt.Errorf("%w : %v", errElementsNotEqual, msg)
				}
			} else {
				keyEnd := spKey[len(spKey)-1]
				keyBase := "." + strings.Join(spKey[:len(spKey)-1], ".")

				err = parseKey(expByte.String(), keyBase, &expMap)
				if err != nil {
					return err
				}
				err = parseKey(actByte.String(), keyBase, &actMap)
				if err != nil {
					return err
				}

				if msg, res := recursiveCompare(keyBase, expMap[keyEnd], actMap[keyEnd]); !res {
					return fmt.Errorf("%w : %v", errElementsNotEqual, msg)
				}
			}
		}
	}

	return nil
}

func parseKey(source, key string, dest any) error {
	source = editInputStringForReadYAMLFormat(source)

	path, err := goccy.PathString("$.TmpKey" + key)
	if err != nil {
		return err
	}

	err = path.Read(strings.NewReader(source), dest)
	return err
}

func recursiveCompare(key string, exp, act any) (string, bool) {
	var result = true
	var retErrMessage = ""

	switch expElem := exp.(type) {
	case []any:
		actElem, ok := act.([]any)
		if !ok {
			retErrMessage += fmt.Sprintf("act doesn't have key : %v \n", key)
			return retErrMessage, false
		}

		if len(expElem) != len(actElem) {
			retErrMessage += fmt.Sprintf("Length of arrays are not same at key %v \n", key)
			retErrMessage += fmt.Sprintf("Expect : %v Actual : %v\n", exp, act)
			return retErrMessage, false
		}

		for i, expValue := range expElem {
			if msgs, res := recursiveCompare(fmt.Sprintf("%v[%v]", key, i), expValue, actElem[i]); !res {
				result = false
				retErrMessage += msgs
			}
		}

	case map[any]any:
		actElem, ok := act.(map[any]any)
		if !ok {
			retErrMessage += fmt.Sprintf("act doesn't have key : %v \n", key)
			return retErrMessage, false
		}

		for k, v := range expElem {
			actValue, ok := actElem[k]
			if ok {
				if msgs, res := recursiveCompare(fmt.Sprintf("%v.%v", key, k), v, actValue); !res {
					result = false
					retErrMessage += msgs
				}
			} else {
				retErrMessage += fmt.Sprintf("Not existing key %v for actual result. %v\n", k, key)
				retErrMessage += fmt.Sprintf("Expect : %v Actual : %v\n", exp, act)
			}
		}
	case map[string]any:
		actElem, ok := act.(map[string]any)

		if !ok {
			retErrMessage += fmt.Sprintf("act doesn't have key : %v \n", key)
			return retErrMessage, false
		}

		for k, v := range expElem {
			actValue, ok := actElem[k]
			if ok {
				if msgs, res := recursiveCompare(fmt.Sprintf("%v.%v", key, k), v, actValue); !res {
					result = false
					retErrMessage += msgs
				}
			} else {
				retErrMessage += fmt.Sprintf("Not existing key %v for actual result. %v\n", k, key)
				retErrMessage += fmt.Sprintf("Expect : %v Actual : %v\n", exp, act)
			}
		}
	default:
		if exp != act {
			retErrMessage += fmt.Sprintf("Values are defferent on Key %v \n", key)
			retErrMessage += fmt.Sprintf("Expect : %v Actual : %v\n", exp, act)
			return retErrMessage, false
		}
	}

	return retErrMessage, result
}

// Add key and shift content for being able to parse in yaml format.
func editInputStringForReadYAMLFormat(source string) string {
	// Split the input data into lines
	lines := strings.Split(source, "\n")

	// Initialize a slice to store the modified lines
	var modifiedLines []string

	// Iterate through the lines
	for _, line := range lines {
		line = strings.ReplaceAll(line, "---", "")
		// if line != "" && (strings.Contains(line, "-") || (strings.Contains(line, ":"))) {
		if line != "" {
			modifiedLine := "  " + line
			modifiedLines = append(modifiedLines, modifiedLine)
		}
	}

	// Join the modified lines with newlines
	return "TmpKey :\n" + strings.Join(modifiedLines, "\n")
}

func GetResourceFromYaml[T any](path string) (T, error) {
	obj, err := decodeManifest(path)
	if err != nil {
		var tmp T
		return tmp, err
	}

	typedValue, ok := obj.(T)
	if !ok {
		var tmp T
		return tmp, errFailedToConvert
	}

	return typedValue, nil
}
